"""Authenticated tracking keeps a read-only pointer and resolves lazy SQL by UUID."""
from copy import copy
import json
from r2.dependency import dependency
from r2.pages import pages


def fetched(client, fixture, cached, rows, url, token):
    # The consumer has a separate *disk* store. Keep the fixture's R2-only
    # payload guard intact and verify both directories for leaked credentials.
    disk = copy(fixture)
    disk.store = fixture.store.parent / "offline"
    disk.params = {}
    try:
        exercise(client, disk, cached, rows, url, token)
    finally:
        disk.stop(required=False)
        disk.verify_files()


def exercise(client, fixture, cached, rows, url, token):
    local = ("--store", fixture.store, "--json")
    version = "default:demo/exp/hosted"
    sql = f'SELECT value FROM "{version}"."flow.tlane:input" ORDER BY value'
    assert b"unknown fetched reference" in client(*local, "sql", sql, fail=True)
    ref = json.loads(client(*local, "fetch", "default:demo", "exp/hosted"))
    assert ref["commit"] == cached["commit"] and ref["git"] == cached["git_sha"]
    unavailable = client(*local, "plan", "flow.tlane:input", "--from", version, fail=True)
    assert b"full pull" in unavailable
    assert not fixture.wire.cut("tracking metadata and Git")
    fixture.stop()
    assert json.loads(client(*local, "sql", sql)) == rows
    read, = fixture.wire.cut("lazy fetched input")
    assert read["method"] == "GET" and read["status"] == 206 and read["match"] and read["range"]
    mixed = sql.partition(" ORDER")[0] + ' CROSS JOIN "flow.tlane:input"'
    assert b"one fetched SQL origin" in client(*local, "sql", mixed, fail=True)
    assert not fixture.wire.cut("mixed origins denied")
    pull = *local, "pull", "default:demo", "exp/hosted"
    sliced = json.loads(client(*pull, "--slice", 'SELECT value FROM "flow.tlane:input" WHERE value < 0'))
    assert sliced["commit"] != cached["commit"]
    read, = fixture.wire.cut("materialize one slice")
    assert read["status"] == 206 and read["range"]
    complete = json.loads(client(*pull))
    assert complete != sliced
    read, = fixture.wire.cut("materialize complete input")
    assert read["status"] == 206 and read["range"]
    assert json.loads(client(*pull)) == complete
    assert not fixture.wire.cut("repeated pull")
    fixture.stop()
    # Removing the credential rules out a hidden upstream read after restart.
    client("auth", "logout")
    assert json.loads(client(*local, "sql", sql)) == rows
    assert json.loads(client(*local, "sql", sql.replace(version, sliced["commit"]))) == [{"value": -4}]
    joined = (f'SELECT a.value FROM "{version}"."flow.tlane:input" a '
              f'JOIN "{sliced["commit"]}"."flow.tlane:input" b ON a.value=b.value')
    assert json.loads(client(*local, "sql", joined)) == [{"value": -4}]
    offline = *local, "--branch", "offline-generator"
    args = "flow.tlane:input", "--from", version
    plan = json.loads(client(*offline, "plan", *args))
    assert plan["seed"]
    seeded = json.loads(client(*offline, "run", *args, "--plan", plan["plan_hash"]))
    assert seeded["status"] == "succeeded" and seeded["leases"] == 0
    inspected = 'SELECT value, _id, _pos FROM "flow.tlane:input" ORDER BY _pos'
    original = inspected.replace("FROM ", f'FROM "{version}".')
    assert json.loads(client(*offline, "sql", inspected)) == json.loads(client(*local, "sql", original))
    assert not fixture.wire.cut("offline full and slice")
    client("auth", "login", url, "--token-file", token)
    push = *local, "push", version, "--to", "default:demo"
    denial = client(*push, "--branch", "main", fail=True)
    assert b"clean Git" in denial, denial
    for _ in range(2):
        receipt = json.loads(client(*push, "--branch", "staging"))
        assert receipt["commit"] == cached["commit"]
    heads = {entry["name"]: entry["commit"] for entry in
             json.loads(client("--store", "default:demo", "--json", "branch"))}
    assert heads["staging"] == heads["exp/hosted"] == ref["commit"]
    assert "main" not in heads
    assert not fixture.wire.cut("protected denial and replayed same-store promotion")
    computed(client, fixture, local)
    historical(client, fixture, local)
    ports_and_blobs(client, fixture, local)
    upload(client, fixture, local)
    keyed(client, fixture, local)
    pages(client, fixture)
    dependency(client, fixture)


def upload(client, fixture, local):
    source = fixture.checkout / "seed.tlane"
    source.write_text("external raw: { value:int }\n")
    try:
        fixture.bare("push source check", "check", "--update-lock", "--codegen")
        edit = *local, "--branch", "seed", "edit", "seed.tlane:raw", "append"
        client(*edit, stdin=b'{"value":73}\n{"value":-21}\n')
        push = *local, "push", "seed", "--to", "default:demo"
        denied = client(*push, "--branch", "main", fail=True)
        assert b"unprotected" in denied, denied
        assert not fixture.wire.cut("protected local upload denied")
        receipt = json.loads(client(*push, "--branch", "incoming"))
        wire = fixture.wire.cut("direct upload and joined verification")
        assert [(w["method"], w["status"]) for w in wire] == [("PUT", 200), ("HEAD", 200), ("GET", 206)]
        assert wire[0]["query"] and wire[0]["none"] == "*" and wire[2]["match"]
        assert json.loads(client(*push, "--branch", "incoming")) == receipt
        assert not fixture.wire.cut("idempotent local push")
        client(*edit, stdin=b'{"value":13}\n')
        client(*push, "--branch", "incoming", fail=True)
        assert not fixture.wire.cut("conflicting push denied")
        query = 'SELECT value FROM "seed.tlane:raw" ORDER BY _pos'
        result = client("--store", "default:demo", "--json", "--branch", "incoming", "sql", query)
        assert json.loads(result) == [{"value": 73}, {"value": -21}]
        read, = fixture.wire.cut("joined read of uploaded input")
        assert read["status"] == 206 and read["match"]
        seed_from_pull(client, fixture, local)
        # Fetching the prior destination grants no blanket overwrite. Only
        # its direct successor can advance the exact observed generation.
        updated = json.loads(client(*push, "--branch", "incoming"))
        assert updated != receipt
        assert fixture.wire.cut("tracked fast-forward")
        assert json.loads(client(*push, "--branch", "incoming")) == updated
        client(*edit, stdin=b'{"value":100}\n')
        client(*push, "--branch", "incoming", fail=True)
        assert not fixture.wire.cut("stale tracked generation rejected")
        result = client("--store", "default:demo", "--json", "--branch", "incoming", "sql", query)
        assert json.loads(result) == [{"value": 73}, {"value": -21}, {"value": 13}]
        assert fixture.wire.cut("unchanged destination after stale push")
    finally:
        source.unlink()
        fixture.bare("restore hosted fixture lock", "check", "--update-lock", "--codegen")


def seed_from_pull(client, fixture, local):
    dest = *local, "--branch", "seeded"
    target = "seed.tlane:raw", "--from", "default:demo/incoming"
    client(*local, "fetch", "default:demo", "incoming")
    online = json.loads(client(*dest, "plan", *target))
    assert online["seed"] and online["destination"] is None
    assert any("egress from r2 to disk" in w for w in online["warnings"]), online
    assert not fixture.wire.cut("preview fetched editable without downloading payloads")
    mixed = ('SELECT a.value FROM "default:demo/incoming"."seed.tlane:raw" a '
             'JOIN "seed.tlane:raw" b ON b.value=a.value ORDER BY a.value')
    assert json.loads(client(*local, "--branch", "seed", "sql", mixed)) == [{"value": -21}, {"value": 73}]
    read, = fixture.wire.cut("join tracked input and local branch without pull")
    assert read["match"] and read["status"] == 206
    run = json.loads(client(*dest, "run", *target, "--plan", online["plan_hash"]))
    assert run["leases"] == 0
    read, = fixture.wire.cut("run fetches pinned source")
    assert read["status"] == 206 and read["match"]
    client(*local, "pull", "default:demo", "incoming")
    assert not fixture.wire.cut("repeated full source transfer")
    fixture.stop()
    dest = *local, "--branch", "offline-seed"
    plan = json.loads(client(*dest, "plan", *target))
    assert plan["seed"] == online["seed"]
    assert not any("egress" in w for w in plan["warnings"]), plan
    short = json.loads(client(*dest, "plan", target[0], "--from", "default:incoming"))
    assert plan["seed"] and short["seed"] == plan["seed"] and plan["destination"] is None
    result = json.loads(client(*dest, "run", *target, "--plan", plan["plan_hash"]))
    assert result["leases"] == 0
    query = 'SELECT value, _pos, _id FROM "seed.tlane:raw" ORDER BY _pos'
    rows = json.loads(client(*dest, "sql", query))
    assert [r["value"] for r in rows] == [73, -21]
    original = json.loads(client(*local, "--branch", "seed", "sql", query))
    assert rows == original[:2] and len(original) == 3
    archived = query.replace('FROM ', f'FROM "{plan["seed"]}".')
    assert json.loads(client(*dest, "sql", archived)) == rows
    client(*dest, "pin", target[0], "--ref", plan["seed"])
    client(*dest, "pin", "rm", target[0])
    assert not fixture.wire.cut("offline seed and row identity")


def keyed(client, fixture, local):
    source = fixture.checkout / "keyed.tlane"
    source.write_text("external raw: { key id:int, value:int }\n")
    try:
        fixture.bare("check keyed source", "check", "--update-lock", "--codegen")
        edit = *local, "--branch", "keyed", "edit", "keyed.tlane:raw", "append"
        client(*edit, stdin=b'{"id":2,"value":10}\n{"id":1,"value":21}\n')
        client(*local, "push", "keyed", "--to", "default:demo", "--branch", "keyed")
        wire = fixture.wire.cut("check pushed primary key index")
        assert [r["method"] for r in wire] == ["PUT", "HEAD", "GET", "GET"]
        assert all(r["match"] for r in wire[2:])
        query = 'SELECT id, value FROM "keyed.tlane:raw" ORDER BY _pos'
        result = client("--store", "default:demo", "--json", "--branch", "keyed", "sql", query)
        assert json.loads(result) == [{"id": 2, "value": 10}, {"id": 1, "value": 21}]
        # Both columns of the block are adjacent in one object: one signed window.
        assert len(fixture.wire.cut("joined keyed read")) == 1
        receiver = copy(fixture)
        receiver.store = fixture.store.parent / "keyed-copy"
        branch = "--store", receiver.store, "--branch", "trial", "--json"
        try:
            client(*branch, "pull", "default:demo", "keyed")
            assert fixture.wire.cut("full keyed transfer")
            target = "keyed.tlane:raw"
            client(*branch, "run", target, "--from", "default:demo/keyed")
            client(*branch, "edit", target, "upsert", stdin=b'{"id":1,"value":13}\n')
            assert json.loads(client(*branch, "sql", query)) == [{"id": 2, "value": 10}, {"id": 1, "value": 13}]
            seed = json.loads(client(*branch, "log"))[-1]
            assert seed["git_sha"] and seed["status"] == "edit"
            changes = json.loads(client(*branch, "diff", seed["commit"] + "..trial"))
            assert any(row.get("Output", {}).get("block") == 0 for row in changes)
            assert not fixture.wire.cut("keyed edit stays local")
        finally:
            receiver.stop(required=False)
            receiver.verify_files()
    finally:
        source.unlink()
        fixture.bare("restore keyed source lock", "check", "--update-lock", "--codegen")


def cross_store(client, project, name, wires, url, root):
    """Two projects with independent owners, bucket keys and joined workers."""
    disk = copy(project)
    disk.store = root / "copy"
    disk.params = {}
    local = "--store", disk.store, "--json"
    source = project.checkout / "copy.tlane"
    query = 'SELECT id, value, _pos, _id FROM "copy.tlane:raw" ORDER BY _pos'
    try:
        if name == "audio":
            source.write_text("external raw: { key id:int, value:int }\n")
            project.bare("check copy source", "check", "--update-lock", "--codegen")
            edit = *local, "--branch", "draft", "edit", "copy.tlane:raw"
            client(*edit, "append", stdin=b'{"id":11,"value":7}\n{"id":5,"value":3}\n{"id":2,"value":9}\n')
            client(*edit, "delete", stdin=b'{"id":5}\n')
            client(*local, "push", "draft", "--to", "default:audio", "--branch", "incoming")
            assert [r["method"] for r in project.wire.cut("sparse upload")] == ["PUT", "HEAD", "GET", "GET"]
            client("auth", "--name", "publisher", "login", url,
                   "--token-file", root / "state/projects/audio/bootstrap.token")
            client(*local, "fetch", "publisher:audio", "incoming")
            assert not project.wire.cut("cross-store tracking")
            return
        push = *local, "push", "publisher:audio/incoming", "--to", "default:audio2"
        client(*push, "--branch", "main", fail=True)
        dst = wires["audio2"][0]
        assert not project.wire.cut("protected copy reads") and not dst.cut("protected copy writes")
        receipt = json.loads(client(*push, "--branch", "stage"))
        reads = project.wire.cut("scoped source ranges")
        assert len(reads) == 2 and all(r["match"] and r["range"] and r["status"] == 206 for r in reads)
        assert [r["method"] for r in dst.cut("copy verification")] == ["PUT", "HEAD", "GET", "GET"]
        assert json.loads(client(*push, "--branch", "stage")) == receipt
        assert not project.wire.cut("copy replay reads") and not dst.cut("copy replay writes")
        original = json.loads(client(*local, "--branch", "draft", "sql", query))
        copied = json.loads(client("--store", "default:audio2", "--branch", "stage", "--json", "sql", query))
        assert original == copied and [r["_pos"] for r in copied] == [0, 2]
        assert len(dst.cut("read copied sparse data")) == 2
    finally:
        disk.stop(required=False)
        if name == "audio" and source.exists():
            source.unlink()
            project.bare("restore registry lock", "check", "--update-lock", "--codegen")


def computed(client, fixture, local):
    # The origin and destination use different owners. All input columns
    # already exist at the destination under the prior hosted run.
    source = *local, "--branch", "result"
    job = json.loads(client(*source, "run", "flow.tlane:input"))
    assert not fixture.wire.cut("computed disk result")
    push = *local, "push", "result", "--to", "default:demo", "--branch", "result-copy"
    copied = json.loads(client(*push))
    verification, = fixture.wire.cut("existing destination bytes need no upload")
    assert verification["method"] == "GET" and verification["match"]
    assert json.loads(client(*push)) == copied
    assert not fixture.wire.cut("computed replay")
    query = 'SELECT value, _pos, _id FROM "flow.tlane:input" ORDER BY _pos'
    dest = "--store", "default:demo", "--branch", "result-copy", "--json"
    assert json.loads(client(*dest, "sql", query)) == json.loads(client(*source, "sql", query))
    read, = fixture.wire.cut("read copied computation")
    assert read["match"] and read["status"] == 206
    assert json.loads(client(*dest, "log"))[0]["git_sha"] == job["git_sha"]


def ports_and_blobs(client, fixture, local):
    graph = fixture.checkout / "bundle.tlane"
    source = fixture.checkout / "bundle.py"
    source.write_text(
        "from pathlib import Path\n"
        "from collections.abc import Iterator\n"
        "import os\n"
        "def both(n: int) -> tuple[list[int], list[int]]:\n"
        "    return [n, n + 1], []\n"
        "def files() -> Iterator[Path]:\n"
        "    for width in (0, 80050, 80050, 68157441):\n"
        "        path = Path(os.environ['TMPDIR']) / f'payload-{width}'\n"
        "        path.write_bytes(b'q' * width)\n"
        "        yield path\n"
    )
    graph.write_text(
        'from "bundle.py" import both, files\n'
        'let inputs = [51, 53]\nlet (first, second) = both(inputs.value)\nlet objects = files()\n'
    )
    try:
        fixture.bare("check bundle", "check", "--update-lock", "--codegen")
        branch = *local, "--branch", "bundle"
        for name in ("first", "objects"):
            fixture.succeeded(json.loads(client(*branch, "run", "bundle.tlane:" + name)))
        assert not fixture.wire.cut("bundle originates on disk")
        push = *local, "push", "bundle", "--to", "default:demo", "--branch", "bundle-copy"
        receipt = json.loads(client(*push))
        requests = fixture.wire.cut("push ports and linked objects")
        blobs = [r for r in requests if "/blobs/packs/" in r["path"]]
        assert [r["method"] for r in blobs] == ["PUT", "HEAD", "GET"]
        assert int(blobs[0]["sent"]) == 80050 and blobs[2]["match"]
        parts = [r for r in requests if "/blobs/standalone/" in r["path"]]
        writes = [int(r["sent"]) for r in parts if r["method"] == "PUT"]
        assert writes == [16777216] * 4 + [1048577], writes
        reads = [r for r in parts if r["method"] == "GET"]
        assert len(reads) == 5 and all(r["match"] for r in reads)
        assert json.loads(client(*push)) == receipt
        assert not fixture.wire.cut("replay includes no blob transfers")
        remote = "--store", "default:demo", "--branch", "bundle-copy", "--json"
        for port, expected in (("first", [51, 52, 53, 54]), ("second", [])):
            query = f'SELECT value, _pos, _id FROM "bundle.tlane:{port}" ORDER BY _pos'
            rows = json.loads(client(*remote, "sql", query))
            assert [r["value"] for r in rows] == expected
            assert rows == json.loads(client(*branch, "sql", query))
        assert fixture.wire.cut("copied sibling results")
        client(*local, "pull", "default:demo", "bundle-copy")
        reads = fixture.wire.cut("offline copy can resolve linked blobs")
        assert reads and all(r["method"] == "GET" and r["match"] for r in reads)
        query = 'SELECT count(value) AS n FROM "default:demo/bundle-copy"."bundle.tlane:objects"'
        assert json.loads(client(*local, "sql", query)) == [{"n": 4}]
        assert not fixture.wire.cut("read pulled objects")
    finally:
        graph.unlink()
        source.unlink()
        fixture.bare("restore bundle lock", "check", "--update-lock", "--codegen")

def historical(client, fixture, local):
    graph = fixture.checkout / "prior.tlane"
    graph.write_text('import "flow.tlane" as f\nlet previous = f.input@"result"\n')
    try:
        fixture.bare("check historical input", "check", "--update-lock", "--codegen")
        branch = *local, "--branch", "prior"
        # A historical name aliases the stored port of its own revision
        # (architecture.md, runtime.md#historical-reads), so it needs no lease.
        fixture.succeeded(json.loads(client(*branch, "run", "prior.tlane:previous")), hit=True)
        assert not fixture.wire.cut("historical projection on disk")
        push = *local, "push", "prior", "--to", "default:demo", "--branch", "prior-copy"
        receipt = json.loads(client(*push))
        requests = fixture.wire.cut("verify immutable historical copy")
        assert requests and all(r["method"] == "GET" and r["match"] for r in requests)
        assert json.loads(client(*push)) == receipt
        assert not fixture.wire.cut("replay historical push")
        remote = "--store", "default:demo", "--branch", "prior-copy", "--json"
        query = 'SELECT value, _pos, _id FROM "prior.tlane:previous" ORDER BY _pos'
        assert json.loads(client(*remote, "sql", query)) == json.loads(client(*branch, "sql", query))
        assert fixture.wire.cut("read copied version with no destination result branch")
    finally:
        graph.unlink()
        fixture.bare("restore historical fixture lock", "check", "--update-lock", "--codegen")
