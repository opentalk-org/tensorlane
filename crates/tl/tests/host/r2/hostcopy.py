"""One listener, two separately authorized projects, one offline copy."""
import json
import subprocess


def hostcopy(client, url, wires):
    source, target = wires["audio"][0], wires["audio2"][0]
    dst = "--store", "default:audio2", "--json"
    remote = "publisher:audio", "incoming"

    def idle(label):
        assert not source.cut(label) and not target.cut(label)

    # Copying needs `branches` here and every table of the source there.
    for name, allowed in (("default", ("--preset", "client")), ("publisher", ("--allow", "read=copy.tlane:raw"))):
        token = client("auth", "--name", name, "token", "create", "guest", *allowed)
        client("auth", "--name", "guest", "login", url, "--token-file", "-", stdin=token)
        if name == "default":
            client("--store", "guest:audio2", "--json", "pull", *remote, fail=True)
        else:
            client(*dst, "pull", "guest:audio", "incoming", fail=True)
    client(*dst, "fetch", "publisher:audio2", "incoming", fail=True)
    idle("both sides must allow the copy")

    # The reverse metadata transfer is restored on a fresh coordinator.
    archive = json.loads(client("--store", "publisher:audio", "--json", "fetch", "default:audio2", "stage"))
    client(*dst, "fetch", *remote)
    idle("metadata handoff")
    pull = *dst, "pull", *remote
    copied = json.loads(client(*pull))
    # A previous cross-store push may already have installed identical packs.
    for req in source.cut("authorized export ranges"):
        assert req["method"] == "GET" and req["status"] == 206 and req["range"] and req["match"]
    for req in target.cut("conditional copy and verification"):
        assert req["method"] in {"PUT", "HEAD", "GET"} and req["query"]
    assert json.loads(client(*pull)) == copied
    idle("same offline snapshot is idempotent")

    query = 'SELECT id, value, _id, _pos FROM "copy.tlane:raw" ORDER BY _pos'
    local = json.loads(client(*dst, "--branch", "stage", "sql", query))
    offline = query.replace('FROM ', 'FROM "publisher:audio/incoming".')
    rows = json.loads(client(*dst, "sql", offline))
    assert rows == local and [(r["id"], r["value"], r["_pos"]) for r in rows] == [(11, 7, 0), (2, 9, 2)]
    assert not source.cut("offline query ignores source")
    for req in target.cut("offline data from the destination"):
        assert req["method"] == "GET" and req["status"] == 206 and req["match"]

    # A hosted slice runs on the joined destination node over signed source
    # ranges and commits under its own identity, distinct from the full copy.
    sliced = json.loads(client(*pull, "--slice", 'SELECT id, value FROM "copy.tlane:raw" WHERE value > 8'))
    assert sliced["commit"] != copied["commit"]
    assert all(r["method"] == "GET" and r["match"] for r in source.cut("slice reads signed ranges"))
    assert {r["method"] for r in target.cut("slice blocks are granted")} <= {"PUT", "HEAD"}
    rows = json.loads(client(*dst, "sql", f'SELECT id, value FROM "{sliced["commit"]}"."copy.tlane:raw"'))
    assert [(r["id"], r["value"]) for r in rows] == [(2, 9)]
    assert not source.cut("slice reads stay offline")
    assert json.loads(client(*dst, "sql", offline)) == local
    # Both reads above use signed destination ranges. Cut them here so the
    # rejected slice below is checked on its own: it must issue no request.
    reads = target.cut("sliced and repeated offline reads")
    assert len(reads) == 4, reads
    assert all(r["method"] == "GET" and r["status"] == 206 and r["match"] for r in reads), reads
    client(*pull, "--slice", 'SELECT a.value FROM "copy.tlane:raw" a JOIN "flow.tlane:input" b ON a.value = b.value',
           fail=True)
    idle("a slice names exactly one stored table")

    return archive["git"]


def clean_fixture(checkout):
    # This project is created in the isolated registry fixture by run.Project.
    def git(*args):
        return subprocess.check_output(
            ["git", "-c", "user.name=test", "-c", "user.email=test@example.org", *args], cwd=checkout
        ).decode().strip()

    assert (checkout / ".git").is_dir() and git("rev-parse", "--show-toplevel") == str(checkout.resolve())
    git("add", ".")
    revision = git("commit-tree", git("write-tree"), "-m", "shared computation")
    git("update-ref", "HEAD", revision, "0" * 40)


def hosted_push(client, wires):
    source, target = wires["audio"][0], wires["audio2"][0]
    hosted = "--store", "publisher:audio", "--json", "push"
    destination = "--to", "collector:audio2", "--branch", "main"
    client(*hosted, "incoming", *destination, fail=True)
    assert not source.cut("an edit cannot attest to a clean run") and not target.cut("protected denial")
    push = *hosted, "exp/shared", *destination
    receipt = json.loads(client(*push))
    assert all(r["method"] == "GET" and r["match"] for r in source.cut("joined read"))
    assert all(r["method"] in {"HEAD","GET","PUT"} for r in target.cut("destination verification"))
    assert json.loads(client(*push)) == receipt
    assert not source.cut("protected push replay") and not target.cut("protected push replay")
    rows = json.loads(client("--store", "collector:audio2", "--json", "--branch", "main",
                             "sql", 'SELECT value FROM "flow.tlane:input" ORDER BY value'))
    assert [r["value"] for r in rows] == [-4, 3, 7, 12]
    assert not source.cut("protected branch reads locally") and target.cut("protected read")
