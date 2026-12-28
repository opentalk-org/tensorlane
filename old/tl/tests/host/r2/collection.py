"""Owner-only physical collection against immutable object versions."""

import json

from werkzeug.wrappers import Response


def collect(client, url, state, name, wire, bucket, path):
    credential = state / "bootstrap.token"
    client("auth", "--name", "collector", "login", url, "--token-file", credential)
    args = "--store", "collector:" + name, "--branch", "exp/shared", "--json", "gc"
    drop = "--drop", "flow.tlane:input"
    [preview] = json.loads(client(*args, *drop, "--dry-run"))
    size = preview["Collection"]["reclaimable_bytes"]
    assert size > 0 and not preview["Collection"]["protected"]
    assert not wire.cut("metadata only preview")
    if name == "audio":
        client(*args, *drop, fail=True)
        assert not wire.cut("R2 lacks exact version deletion")
        # Automatic modes plan from metadata but are denied the same way.
        config = "--store", "collector:" + name, "--json", "gc", "--config", "set"
        client(*config, '{"mode":"ttl","ttl":0}')
        *_, summary = json.loads(client(*args, "--dry-run"))
        assert summary["Collection"]["dry_run"] and summary["Collection"]["deleted_bytes"] == 0
        assert not wire.cut("automatic preview reads only metadata")
        client(*args, fail=True)
        assert not wire.cut("automatic collection denied without exact versions")
        client(*config, '{"mode":"manual"}')
        return

    # A new generation can have an identical content ETag. Only the version
    # installed by the accepted receipt belongs to this project.
    key = path.split("/", 2)[2]
    object_ref = dict(Bucket=bucket, Key=key)
    original = wire.client.get_object(**object_ref)
    body = original["Body"].read()
    newer = wire.client.put_object(**object_ref, Body=body)
    assert newer["ETag"] == original["ETag"]
    assert newer["VersionId"] != original["VersionId"]
    wire.cut("same content, newer version")

    app = wire.app

    def interrupt(env, done):
        if env["REQUEST_METHOD"] == "DELETE":
            return Response("temporary", status=503)(env, done)
        return app(env, done)

    wire.app = interrupt
    try:
        client(*args, *drop, fail=True)
    finally:
        wire.app = app
    records = wire.cut("retirement persists after interrupted DELETE")
    assert [r["status"] for r in records] == [200, 503]
    [applied] = json.loads(client(*args))
    assert applied["Collection"]["deleted_bytes"] == len(body)
    resumed = wire.cut("drain retired page")
    assert [r["status"] for r in resumed] == [200, 204]
    for head, deletion in [records, resumed]:
        assert head["method"] == "HEAD" and deletion["method"] == "DELETE"
        assert head["path"] == deletion["path"] == path
        assert head["params"] == deletion["params"] == [("versionId", original["VersionId"])]
        assert deletion["match"] == original["ETag"]
    [empty] = json.loads(client(*args))
    assert empty["Collection"]["deleted_bytes"] == 0
    assert not wire.cut("no duplicate deletion")
    versions = wire.client.list_object_versions(Bucket=bucket, Prefix=key)
    assert [v["VersionId"] for v in versions["Versions"]] == [newer["VersionId"]]
    wire.cut("surviving version")


def compact(client, project, wire):
    flow = project.checkout / "flow.tlane"
    source = flow.read_text()
    args = "--store", "collector:audio2", "--branch", "exp/repack", "--json"
    try:
        flow.write_text(source + """
let paired = sql`SELECT value+101 AS x, value+201 AS y FROM ${input}`
let retained = sql`SELECT value+101 AS x FROM ${input}`
""")
        project.bare("check shared columns", "check", "--update-lock", "--codegen")
        for table in ("paired", "retained"):
            project.succeeded(json.loads(client(*args, "run", "flow.tlane:" + table)))
            wire.cut("write " + table)
    finally:
        flow.write_text(source)
        project.bare("restore shared columns", "check", "--update-lock", "--codegen")

    app = wire.app
    replacement = []

    def damaged_copy(env, done):
        method = env["REQUEST_METHOD"]
        if method == "PUT":
            replacement.append(env["PATH_INFO"])
        if method == "GET" and env["PATH_INFO"] in replacement:
            response = Response.from_app(app, env, buffered=True)
            data = bytearray(response.data)
            data[0] ^= 1
            response.data = bytes(data)
            return response(env, done)
        return app(env, done)

    wire.app = damaged_copy
    try:
        client(*args, "gc", "--drop", "flow.tlane:paired", fail=True)
    finally:
        wire.app = app
    failed = wire.cut("reject damaged replacement before deletion")
    assert len(replacement) == 1
    assert [r["method"] for r in failed] == ["GET", "PUT", "HEAD", "GET"]
    assert failed[0]["match"] and failed[-1]["path"] == replacement[0]

    def read_retained():
        rows = json.loads(client(*args, "sql", 'SELECT x FROM "flow.tlane:retained" ORDER BY x'))
        assert [row["x"] for row in rows] == [97, 104, 108, 113]
        [get] = wire.cut("surviving shared column")
        return get["path"]

    old = read_retained()
    assert old == failed[0]["path"]

    def lost_ack(env, done):
        if env["REQUEST_METHOD"] == "PUT":
            saved = Response.from_app(app, env, buffered=True)
            assert saved.status_code == 200
            return Response("temporary", status=503)(env, done)
        return app(env, done)

    wire.app = lost_ack
    try:
        client(*args, "gc", fail=True)
    finally:
        wire.app = app
    lost = wire.cut("replacement installed but worker lost the acknowledgment")
    assert [r["method"] for r in lost] == ["GET", "PUT"]
    orphan = lost[-1]["path"]
    assert read_retained() == old
    [result] = json.loads(client(*args, "gc"))
    assert result["Collection"]["deleted_bytes"] > 0
    retry = wire.cut("worker verified relocation")
    [put] = [r for r in retry if r["method"] == "PUT"]
    assert put["query"] and put["none"] == "*"
    assert [r["path"] for r in retry if r["method"] == "GET"] == [old, put["path"]]
    assert any(r["method"] == "DELETE" and r["path"] == old for r in retry)
    assert [r["method"] for r in retry if r["path"] == orphan] == ["HEAD"]
    assert read_retained() == put["path"]
