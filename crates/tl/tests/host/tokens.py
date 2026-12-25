"""A token for one table of one branch, and the tokens it cannot create."""
import json


def exercise(client, fixture, url):
    branch = "--branch", "exp/hosted"
    create = "auth", "--name", "default", "token", "create"
    narrow = "reader", "--only-branch", "exp/hosted", "--allow", "read=flow.tlane:input"
    client("auth", "--name", "restricted", "token", "create", *narrow, fail=True)
    client(*create, "broken", "--allow", "read=flow.tlane:input", "--allow", "code", fail=True)

    token = client(*create, *narrow)
    login = "auth", "--name", "reader", "login", url, "--token-file", "-"
    client(*login, stdin=token)
    store = "--store", "reader:demo"
    read = *store, *branch, "sql"
    query = 'SELECT value FROM "flow.tlane:input" ORDER BY value'
    for statement in (
        "SELECT * FROM logs",
        'SELECT * FROM "flow.tlane:doubled"',
        'SELECT * FROM "flow.tlane:input" UNION ALL SELECT * FROM "flow.tlane:doubled"',
    ):
        client(*read, statement, fail=True)
    assert [line.split()[0] for line in client(*store, "branch").decode().splitlines()] == ["exp/hosted"]
    client(*store, "--branch", "main", "sql", query, fail=True)
    client(*store, "secret", "ls", fail=True)
    client(*store, *branch, "run", "flow.tlane:input", fail=True)
    assert not fixture.wire.cut("denials before worker dispatch")
    rows = json.loads(client(*read, query, "--json"))
    assert [row["value"] for row in rows] == [-4, 3, 7, 12]
    hit, = fixture.wire.cut("one-table projection")
    assert hit["method"] == "GET" and hit["query"] and hit["status"] == 206

    client("auth", "--name", "default", "token", "revoke", "reader")
    client(*read, query, fail=True)
    client(*login, stdin=token, fail=True)
    assert not fixture.wire.cut("revoked token")
