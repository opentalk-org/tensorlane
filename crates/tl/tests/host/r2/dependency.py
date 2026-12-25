"""Mounted snapshots in a separate consumer store via authenticated pull."""
from copy import copy
import json
import subprocess


def dependency(client, fixture):
    """Only a clean run for the pinned SHA can supply mounted data offline."""
    disk = copy(fixture)
    disk.store = fixture.store.parent / "dep-store"
    root = disk.checkout = fixture.checkout.parent / "dep-fixture"
    root.mkdir()

    def git(*args):
        return subprocess.check_output(
            ["git", "-c", "user.name=test", "-c", "user.email=test@example.org", *args], cwd=root
        ).decode().strip()

    git("init", "-q")
    manifest = root / "tl.toml"
    manifest.write_text("[project]\nbranch='release-artifacts'\n")
    dataset = root / "dataset.tlane"
    dataset.write_text("let records = [73,11,73]\n")
    git("add", "tl.toml", "dataset.tlane")
    tree = git("write-tree")
    pin = git("commit-tree", tree, "-m", "published dataset")
    other = git("commit-tree", tree, "-m", "same tree, wrong pin")
    git("update-ref", "HEAD", pin)
    branch = "release-artifacts"
    upstream = "--json", "--store", "default:demo", "--branch", branch
    job = json.loads(client(*upstream, "run", "dataset.tlane:records", cwd=root))
    inspect = 'SELECT value, _pos, _id FROM "dataset.tlane:records" ORDER BY _pos'
    original = json.loads(client(*upstream, "sql", inspect, cwd=root))
    assert fixture.wire.cut("publish clean default-branch dependency")
    local = "--json", "--store", disk.store, "--branch", "trial", "--locked"

    def consume(*args, **kwargs):
        return client(*local, *args, cwd=root, **kwargs)

    try:
        dataset.unlink()
        program = (
            'import "@audio/dataset.tlane" as d\nlet rows = d.records\n'
            'let selected = sql`SELECT value FROM ${rows} WHERE value>20`\n'
        )
        (root / "consumer.tlane").write_text(program)
        declaration = "[deps.audio]\ngit='https://github.com/example/audio'\nrev='published'\n"
        manifest.write_text(declaration + "store=true\n")
        lock = root / "tl.lock"
        lock.write_text(declaration + f"sha='{pin}'\n")
        target = "consumer.tlane:selected"
        assert b"missing required snapshot" in consume("plan", target, fail=True)
        client("--store", disk.store, "pull", "default:demo", branch, cwd=root)
        assert fixture.wire.cut("copy immutable dependency")
        disk.stop()
        lock.write_text(declaration + f"sha='{other}'\n")
        assert b"missing required snapshot" in consume("plan", target, fail=True)
        lock.write_text(declaration + f"sha='{pin}'\n")
        manifest.write_text(declaration + "store='default:other'\n")
        assert b"missing required snapshot" in consume("plan", target, fail=True)
        for mode in ("true", "'required'", "'default:demo'"):
            manifest.write_text(declaration + f"store={mode}\n")
            plan = json.loads(consume("plan", target))
            origin, = [node["origin"] for node in plan["nodes"] if "origin" in node]
            assert origin["store"] and origin["commit"] == job["commit"]
            assert origin["ports"] == {"": ["value:int"]}
            result = json.loads(consume("run", target, "--plan", plan["plan_hash"]))
            assert result["status"] == "succeeded"
            if mode != "true":
                assert result["leases"] == 0
        assert json.loads(consume("sql", inspect.replace("dataset.tlane:records", "consumer.tlane:rows"))) == original
        query = 'SELECT value FROM "consumer.tlane:selected" ORDER BY _pos'
        assert json.loads(consume("sql", query)) == [{"value": 73}, {"value": 73}]
        origins = "SELECT DISTINCT origin_commit FROM nodes WHERE origin_store IS NOT NULL"
        assert json.loads(consume("sql", origins)) == [{"origin_commit": job["commit"]}]
        assert not fixture.wire.cut("offline dependency planning and execution")
        # A newer successful run at the same pin must not silently reuse the
        # old data authority. Its manifest still permits historical reads.
        previous = json.loads(consume("plan", target))["plan_hash"]
        (root / "consumer.tlane").unlink()
        lock.unlink()
        dataset.write_bytes(git("show", "HEAD:dataset.tlane").encode()+b"\n")
        manifest.write_bytes(git("show", "HEAD:tl.toml").encode()+b"\n")
        newer = json.loads(client(*upstream, "run", "dataset.tlane:records", cwd=root))
        assert newer["commit"] != job["commit"] and newer["leases"] == 0
        client("--store", disk.store, "fetch", "default:demo", branch, cwd=root)
        dataset.unlink()
        (root / "consumer.tlane").write_text(program)
        manifest.write_text(declaration + "store='default:demo'\n")
        lock.write_text(declaration + f"sha='{pin}'\n")
        refreshed = json.loads(consume("plan",target))
        assert refreshed["plan_hash"] != previous
        assert any("egress" in w for w in refreshed["warnings"]), refreshed
        assert json.loads(consume("sql", query)) == [{"value": 73}, {"value": 73}]
        assert not fixture.wire.cut("fetched dependency preview needs no payloads")
        assert b"PlanStale" in consume("run",target,"--plan",previous,fail=True)
        assert not fixture.wire.cut("stale proposal rejected before materialization")
        updated = json.loads(consume("run",target,"--plan",refreshed["plan_hash"]))
        assert updated["status"]=="succeeded"
        assert json.loads(consume("sql",origins))==[{"origin_commit":newer["commit"]}]
        client("--store", disk.store, "pull", "default:demo", branch, cwd=root)
        assert not fixture.wire.cut("refresh authority while reusing verified local payloads")
        assert b"PlanStale" in consume("run", target, "--plan", previous, fail=True)
    finally:
        disk.stop(required=False)
        disk.verify_files()
