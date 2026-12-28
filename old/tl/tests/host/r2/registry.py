"""One listener, two bucket-specific signing identities, separate nodes."""
import json
import os
from pathlib import Path
import selectors
import sqlite3
import subprocess
import tempfile
import time

from hosted import worker
from r2.collection import collect, compact
from r2.hostcopy import clean_fixture, hostcopy, hosted_push
from wire import serve


def exercise(project, binary, python):
    clean_fixture(project.checkout)
    with serve() as second, tempfile.TemporaryDirectory() as path:
        root = Path(path)
        home = dict(PATH=os.environ["PATH"], HOME=path, TMPDIR=path, GIT_CEILING_DIRECTORIES=path)
        wires = {"audio": (project.wire, project.bucket), "audio2": (second, second.bucket())}
        second.client.put_bucket_versioning(
            Bucket=wires["audio2"][1], VersioningConfiguration={"Status": "Enabled"}
        )
        second.cut("enable immutable versions")
        config = "root='state'\nlisten='127.0.0.1:0'\n"
        buckets = ""
        for name, (wire, bucket) in wires.items():
            provider = "provider='r2'" if name == "audio" else "provider='s3'\nregion='us-east-1'"
            config += (
                f"[project.{name}]\norg='test'\ndurability='local'\nbucket='{name}'\n"
            )
            buckets += (
                f"[bucket.{name}]\n{provider}\nname='{bucket}'\nendpoint='{wire.endpoint}'\n"
                f"credentials_file='{root}/{name}.toml'\n"
            )
            credentials = root / (name + ".toml")
            credentials.touch(mode=0o600)
            credentials.write_text(f"access_key_id='{wire.access}'\nsecret_access_key='{wire.secret}'\n")
        config += "[project.denied]\norg='other'\ndurability='local'\nbucket='audio2'\n"
        settings = root / "server.toml"
        settings.write_text(config + buckets)
        cli = [binary, "server"]
        credentials.chmod(0o644)
        denied = subprocess.run(cli, env=home, cwd=root, capture_output=True, timeout=10)
        assert denied.returncode and b"private" in denied.stderr, denied.stderr
        credentials.chmod(0o600)
        server = subprocess.Popen(cli, env=home, cwd=root, stderr=subprocess.PIPE)
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(server.stderr, selectors.EVENT_READ)
                assert selector.select(10)
            ready = server.stderr.readline().decode().strip()
            assert ready.startswith("listening on "), ready
            url = "http://" + ready.split()[-1]
            client_path = root / "client"
            client_path.mkdir()

            def client(*args, fail=False, stdin=None):
                env = dict(home, HOME=str(client_path))
                out = subprocess.run([binary, *args], env=env, cwd=project.checkout,
                                     input=stdin, capture_output=True, timeout=20)
                assert bool(out.returncode) == fail, out.stdout + out.stderr
                return out.stdout

            for name, (wire, bucket) in wires.items():
                state = root / "state/projects" / name
                client("auth", "login", url, "--token-file", state / "bootstrap.token")
                other = next(key for key in wires if key != name)
                client("--store", "default:" + other, "branch", fail=True)
                node = root / name
                node.mkdir()
                env = dict(home, HOME=str(node), TMPDIR=str(node), TL_WORKER_PYTHON=str(python))
                with worker(client, binary, dict(cwd=node, env=env)) as joined:
                    args = "--store", "default:" + name, "--branch", "exp/shared"
                    deadline = time.monotonic() + 10
                    while True:
                        out = subprocess.run([binary, *args, "sql", "SELECT 1"], cwd=project.checkout,
                                             env=dict(home, HOME=str(client_path)), capture_output=True, timeout=10)
                        if not out.returncode:
                            break
                        assert joined.poll() is None and time.monotonic() < deadline, out.stderr
                        time.sleep(0.05)
                    run = *args, "run", "flow.tlane:input", "--json"
                    project.succeeded(json.loads(client(*run)))
                    uploaded, checked = wire.cut("registry " + name)
                    assert uploaded["method"] == "PUT" and uploaded["query"] and checked["method"] == "HEAD"
                    assert uploaded["path"].startswith(f"/{bucket}/")
                    project.succeeded(json.loads(client(*run)), hit=True)
                    assert not wire.cut("registry cache " + name)
                    assert not wires[other][0].cut("no cross-project requests")
                    from transfer import cross_store
                    cross_store(client, project, name, wires, url, root)
                    if name == "audio2":
                        archived = hostcopy(client, url, wires)
                    reader = client("auth", "--name", "default", "token", "create", "reader", "--only-branch", "exp/shared",
                                    "--allow", "read=flow.tlane:input")
                    client("auth", "--name", "share", "login", url, "--token-file", "-", stdin=reader)
                    read = "--store", "share:" + name, "--branch", "exp/shared", "sql"
                    rows = json.loads(client(*read, 'SELECT value FROM "flow.tlane:input" ORDER BY value', "--json"))
                    assert [row["value"] for row in rows] == [-4, 3, 7, 12]
                    (download,) = wire.cut("one-table token " + name)
                    assert download["method"] == "GET" and download["status"] == 206 and download["query"]
                    assert not wires[other][0].cut("no recipient-bucket requests")
                    collect(client, url, state, name, wire, bucket, uploaded["path"])
                    if name == "audio2":
                        compact(client, project, wire)
                        hosted_push(client, wires)
        finally:
            server.terminate()
            server.wait(timeout=10)

        # Independently recover the first project in the other bucket.
        kek = root / "key"
        kek.touch(mode=0o600)
        kek.write_bytes(os.urandom(32))
        home["TL_KEK_FILE"] = str(kek)
        base = ("listen='127.0.0.1:0'\nroot='state/projects/audio'\n"
                "[project.audio]\norg='test'\ndurability='local'\nbucket='audio'\n") + buckets

        def offline(config, fail=False):
            settings.write_text(config)
            result = subprocess.run(cli, cwd=root, env=home, capture_output=True, timeout=20)
            assert bool(result.returncode) == fail, result.stderr
            return result.stderr.split()[-1]

        copy = "[backup.copy]\nexport='independent.tlb'\nbucket='audio2'\n"
        # Aborting a copy before publication leaves only provisional roots.
        # The next offline owner consumes those while retaining unrelated pins.
        db = root / "state/projects/audio/stores/audio/catalog/catalog.sqlite"

        def pins():
            with sqlite3.connect(f"file:{db}?mode=ro", uri=True) as catalog:
                return {row[0] for row in catalog.execute(
                    "SELECT id FROM authority WHERE id LIKE 'backup/%' OR id='control/export-preparing'")}

        with sqlite3.connect(f"file:{db}?mode=ro", uri=True) as catalog:
            inventory = [row[0] for row in catalog.execute("SELECT id FROM packs ORDER BY id")]
        assert len(inventory) == 2  # both the computed input and the pushed edit

        def expect(wire, label, methods):
            records = wire.cut(label)
            expected = [(method, key) for method in methods[0] for key in inventory]
            expected.extend((method, key) for key in inventory for method in methods[1])
            assert [(r["method"], r["path"].split("/", 2)[2]) for r in records] == expected, label

        offline(base + copy.replace("bucket='audio2'", "bucket='audio'"), fail=True)
        expect(project.wire, "aborted mirror", (["HEAD"], []))
        pending = pins()
        assert "control/export-preparing" in pending and len(pending) > 1
        assert not (root / "independent.tlb").exists()
        # Install another file after checking the destination and before
        # publication. Recovery must preserve the collision and reuse the
        # exact verified archive even when the owner process is replaced.
        archive = root / "independent.tlb"
        app = second.app

        def collide(env, done):
            if not archive.exists():
                archive.write_bytes(b"occupied")
            return app(env, done)

        second.app = collide
        try:
            offline(base + copy, fail=True)
        finally:
            second.app = app
        assert archive.read_bytes() == b"occupied"
        archive.rename(root / "competing")
        assert pins().isdisjoint(pending)
        expect(project.wire, "read original", (["HEAD"], ["GET"]))
        expect(second, "write and verify mirror", ([], ["HEAD", "PUT", "GET"]))
        mark = offline(base + copy)
        expect(second, "verify staged archive before publication", (["HEAD"], []))
        assert not project.wire.cut("resume without copying from origin")
        offline(base + copy.replace("export='independent.tlb'", "export='second.tlb'"))
        # A verified copy is reused while ETag and generation match on both
        # sides, so a repeated backup costs one HEAD per pack on each bucket.
        expect(second, "mirror reuse", (["HEAD"], []))
        expect(project.wire, "verify immutable origin", (["HEAD"], []))
        restored = base.replace("state/projects/audio", "recovered").replace("bucket='audio'", "bucket='audio2'")
        assert offline(restored + "[backup]\nrestore='independent.tlb'\n") == mark
        mirrors = list((root / "recovered/stores/audio/origins").iterdir())
        assert len(mirrors) == 1
        restored_sha = subprocess.check_output(
            ["git", "rev-parse", "--verify", f"refs/tl/staged/{archived}^{{commit}}"], cwd=mirrors[0]
        )
        assert restored_sha.decode().strip() == archived
        expect(second, "mirror restore", (["HEAD"], []))
        assert not project.wire.cut("restore independent of original")
        expiry = base + "[backup]\nexpire='independent.tlb'\n"
        assert offline(expiry) == mark
        offline(expiry, fail=True)
        assert (root / "independent.tlb").is_file()
        settings.write_text(restored)
        server = subprocess.Popen(cli, cwd=root, env=home, stderr=subprocess.PIPE)
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(server.stderr, selectors.EVENT_READ)
                assert selector.select(10)
            ready = server.stderr.readline().decode().strip()
            assert ready.startswith("listening on "), ready
            client("auth", "login", "http://" + ready.split()[-1], "--token-file", root / "recovered/bootstrap.token")
            with worker(client, binary, dict(cwd=node, env=env)) as joined:
                query = "--store", "default:audio", "--branch", "exp/shared", "sql"
                deadline = time.monotonic() + 10
                while True:
                    out = subprocess.run([binary, *query, "SELECT 1"], cwd=project.checkout,
                                         env=dict(home, HOME=str(client_path)), capture_output=True, timeout=10)
                    if not out.returncode:
                        break
                    assert joined.poll() is None and time.monotonic() < deadline, out.stderr
                    time.sleep(0.05)
                rows = json.loads(client(*query, 'SELECT value FROM "flow.tlane:input" ORDER BY value', "--json"))
                assert [row["value"] for row in rows] == [-4, 3, 7, 12]
                assert [r["method"] for r in second.cut("mirrored SQL")] == ["GET"]
                assert not project.wire.cut("no origin access after restore")
        finally:
            server.terminate()
            server.wait(timeout=10)
