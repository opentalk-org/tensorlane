"""Private Unix sockets, physical streaming standby, no external database."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import selectors
import subprocess
import tempfile
import time


@contextmanager
def cluster(path):
    env = dict(PATH=os.environ["PATH"], HOME=str(path), TMPDIR=str(path), PGUSER="test_owner",
               PGDATABASE="postgres", PGHOST=str(path), PGPORT="22441")

    def pg(*args):
        return subprocess.check_output(args, env=env, stderr=subprocess.STDOUT, timeout=30)

    def sql(statement, standby=False):
        port = "22442" if standby else env["PGPORT"]
        return pg("psql", "-XAtw", "-p", port, "-v", "ON_ERROR_STOP=1", "-c", statement).strip()

    @contextmanager
    def server(name, port):
        ctl = ("pg_ctl", "-D", path / name, "-l", path / (name + ".log"))
        pg(*ctl, "start", "-o", f"-k {path} -p {port} -h ''")
        try:
            yield
        finally:
            if (path / name / "postmaster.pid").exists():
                pg(*ctl, "stop", "-m", "immediate")

    @contextmanager
    def replicate(name, port):
        pg("pg_basebackup", "-D", path / name, "-X", "stream", "-R")
        with server(name, port):
            sql("ALTER SYSTEM SET synchronous_standby_names='*'")
            sql("SELECT pg_reload_conf()")
            deadline = time.monotonic() + 8
            while sql("SELECT COUNT(*) FROM pg_stat_replication WHERE sync_state='sync'") != b"1":
                assert time.monotonic() < deadline
                time.sleep(0.05)
            yield

    @contextmanager
    def promote(probe):
        pg("pg_ctl", "-D", path / "primary", "stop", "-m", "immediate")
        pg("pg_ctl", "-D", path / "standby", "promote", "-w")
        env["PGPORT"] = "22442"
        probe()
        with replicate("replacement", 22443):
            yield

    pg("initdb", "--username=test_owner", "--encoding=UTF8", "--locale=C",
       "--auth-local=trust", "--auth-host=reject", path / "primary")
    with server("primary", 22441):
        with replicate("standby", 22442):
            yield sql, promote


def exercise(fixture, binary, worker):
    from registry import exercise as registry
    registry(fixture, binary, worker)
    with tempfile.TemporaryDirectory(prefix="tlpg-") as directory:
        root = Path(directory)
        with cluster(root) as (sql, promote):
            migrate(root, sql, promote, fixture, binary, worker)


def migrate(root, sql, promote, fixture, binary, worker):
    def home(name, **extra):
        path = root / name
        path.mkdir()
        return dict(PATH=os.environ["PATH"], HOME=str(path), TMPDIR=str(path), **extra)

    join = root / "join"
    join.write_bytes(os.urandom(32))
    join.chmod(0o600)
    client_env = home("client", TL_JOIN_KEY_FILE=str(join))
    server_env = home("server", **fixture.params)
    node_env = home("node", TL_WORKER_PYTHON=str(worker), TL_JOIN_KEY_FILE=str(join))
    kek = root / "recovery"
    kek.write_bytes(os.urandom(32))
    kek.chmod(0o600)
    server_env["TL_KEK_FILE"] = str(kek)
    config = root / "server.toml"
    base = f"listen='127.0.0.1:0'\nroot='{root}/state'\n[project.demo]\norg='test'\ndurability='local'\n"
    pg = f"\n[postgres]\nsocket='{root}'\nuser='test_owner'\ndatabase='postgres'\nport=22441\n"
    bootstrap_path = root / "state/bootstrap.token"
    branch = "--branch", "exp/migration"
    target = "flow.tlane:input"

    def client(*args):
        result = subprocess.run([binary, *args], env=client_env, cwd=fixture.checkout,
                                capture_output=True, timeout=20)
        assert not result.returncode, result.stdout + result.stderr
        return result.stdout

    def request(*args):
        return json.loads(client("--store", "default:demo", "--json", *branch, *args))

    @contextmanager
    def pause_replay():
        sql("SELECT pg_wal_replay_pause()", True)
        try:
            deadline = time.monotonic() + 5
            while sql("SELECT pg_get_wal_replay_pause_state()", True) != b"paused":
                assert time.monotonic() < deadline
                time.sleep(0.05)
            yield
        finally:
            sql("SELECT pg_wal_replay_resume()", True)
        deadline = time.monotonic() + 5
        while sql("SELECT pg_try_advisory_lock(730497441)") != b"t":
            assert time.monotonic() < deadline
            time.sleep(0.05)

    @contextmanager
    def owner(settings):
        config.write_text(base + settings)
        server = subprocess.Popen([binary, "server"], cwd=root, env=server_env, stderr=subprocess.PIPE)
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(server.stderr, selectors.EVENT_READ)
                assert selector.select(15), "server failed to start"
            ready = server.stderr.readline().decode().strip()
            assert ready.startswith("listening on "), ready
            url = "http://" + ready.split()[-1]
            client("auth", "login", url, "--token-file", bootstrap_path)
            token = client("auth", "--name", "default", "token", "create", "node", "--preset", "worker")
            broken = json.loads(token)
            assert set(broken) == {"sealed_join"}
            broken["sealed_join"][0] ^= 1
            invalid = subprocess.run([binary, "node", "--join-token-file", "-"], cwd=root,
                                     env=node_env, input=json.dumps(broken).encode(),
                                     capture_output=True, timeout=5)
            assert invalid.returncode and not invalid.stdout
            node = subprocess.Popen([binary, "node", "--join-token-file", "-"], cwd=root,
                                    env=node_env, stdin=subprocess.PIPE, stderr=subprocess.PIPE)
            try:
                node.stdin.write(token)
                node.stdin.close()
                deadline = time.monotonic() + 6
                while True:
                    query = [binary, "--store", "default:demo", "sql", "SELECT 1"]
                    result = subprocess.run(query, cwd=fixture.checkout, env=client_env,
                                            capture_output=True, timeout=5)
                    if result.returncode == 0:
                        break
                    if node.poll() is not None:
                        raise AssertionError(node.stderr.read().decode())
                    assert time.monotonic() < deadline, result.stderr
                    time.sleep(0.05)
                yield url
            finally:
                node.kill()
                node.wait(timeout=5)
        finally:
            server.kill()
            server.wait(timeout=5)

    def backup(action, path, success=True, settings=""):
        config.write_text(base + settings + f"\n[backup]\n{action}='{path}'\n")
        result = subprocess.run([binary, "server"], cwd=root, env=server_env,
                                capture_output=True, timeout=15)
        assert not result.stdout
        assert (result.returncode == 0) == success, result.stderr
        if success:
            assert b"verified backup watermark " in result.stderr
            return result.stderr.split()[-1]
        assert b"verified backup watermark " not in result.stderr

    archive = root / "backup"
    state = root / "state"
    with owner(""):
        initial = request("run", target)
        fixture.succeeded(initial)
        created, header = fixture.wire.cut("SQLite seed")
        assert created["method"] == "PUT" and header["method"] == "HEAD"
        payload = dict(Bucket=fixture.bucket, Key=created["path"].split("/", 2)[2])
        backup("export", archive, success=False)
        archived = root / "archived.token"
        archived.write_text(json.loads(client("auth", "--name", "default", "token", "create", "client", "--preset", "client"))["token"])
        bootstrap = (state / "bootstrap.token").read_bytes()
        secret = os.urandom(24).hex().encode()
        result = subprocess.run([binary, "--store", "default:demo", "secret", "set", "TEST"],
                                input=secret, cwd=fixture.checkout, env=client_env,
                                timeout=10, capture_output=True)
        assert result.returncode == 0 and not result.stdout
    mark = backup("export", archive)
    assert [r["method"] for r in fixture.wire.cut("verified export")] == ["HEAD"]
    backup("export", archive, success=False)
    backup("restore", archive, success=False)
    state.rename(root / "old")
    data = archive.read_bytes()
    assert not any(token in data for token in [secret, bootstrap, b"SQLite format", initial["git_sha"].encode()])
    broken = root / "broken"
    for body in [data[:-1], data + b"x", data[:100] + bytes([data[100] ^ 1]) + data[101:]]:
        broken.write_bytes(body)
        backup("restore", broken, success=False)
        assert not state.exists()
    key = kek.read_bytes()
    kek.write_bytes(os.urandom(32))
    backup("restore", archive, success=False)
    assert not state.exists()
    kek.write_bytes(key)
    # A same-size replacement must fail verification before activation.
    original = fixture.wire.client.get_object(**payload)["Body"].read()
    fixture.wire.client.put_object(**payload, Body=bytes([original[0] ^ 1]) + original[1:])
    fixture.wire.cut("alter test generation")
    backup("restore", archive, success=False)
    assert not state.exists()
    assert [r["method"] for r in fixture.wire.cut("wrong generation rejected")] == ["HEAD"]
    fixture.wire.client.put_object(**payload, Body=original)
    fixture.wire.cut("restore test generation")
    assert backup("restore", archive) == mark
    assert [r["method"] for r in fixture.wire.cut("verified restore")] == ["HEAD"]
    assert not (state / "bootstrap.token").exists() and not list(state.glob("grant-*"))
    assert len(list((state / "revoked").glob("grant-*"))) >= 2
    config.write_text(f"token_file='{root}/old/bootstrap.token'\n" + base)
    reused = subprocess.run([binary, "server"], cwd=root, env=server_env, capture_output=True, timeout=10)
    assert reused.returncode and b"rotate bootstrap credentials" in reused.stderr
    assert not (state / "bootstrap.token").exists()
    with owner("") as url:
        assert (state / "bootstrap.token").read_bytes() != bootstrap
        # Restore issues a fresh authority. A role token from the archive is revoked.
        stale = subprocess.run([binary, "auth", "--name", "archived", "login", url, "--token-file", archived],
                               env=client_env, cwd=fixture.checkout, capture_output=True, timeout=10)
        assert stale.returncode and not stale.stdout
        assert client("--store", "default:demo", "secret", "ls") == b"TEST\n"
        fixture.succeeded(request("run", target), hit=True)
        assert not fixture.wire.cut("restored SQLite cache")
    # Lose the client acknowledgement of the migration COMMIT. The original
    # SQLite owner must remain fenced until the same cutover is resumed.
    cutover = pg + "migrate=true\n"
    with pause_replay():
        config.write_text(base + cutover)
        interrupted = subprocess.run([binary, "server"], cwd=root, env=server_env,
                                     capture_output=True, timeout=16)
        assert interrupted.returncode and b"owner fenced" in interrupted.stderr, interrupted.stderr
    config.write_text(base)
    denied = subprocess.run([binary, "server"], cwd=root, env=server_env, capture_output=True, timeout=10)
    assert denied.returncode and b"cutover in progress" in denied.stderr
    with owner(cutover):
        cached = request("run", target)
        fixture.succeeded(cached, hit=True)
        assert not fixture.wire.cut("migration and cached run without payload traffic")
        for standby in [False, True]:
            head = sql("SELECT convert_from(body,'UTF8')::json->>'commit' FROM tensorlane.branches "
                       "WHERE id='exp/migration'", standby)
            assert head.decode() == cached["commit"]
        assert sql("SELECT pg_try_advisory_lock(730497441)") == b"f"
        fixture.succeeded(request("run", "flow.tlane:doubled"))
        assert [r["method"] for r in fixture.wire.cut("PostgreSQL cold map")] == ["GET","PUT","HEAD"]
    repository = root / "state/repositories/demo"
    repository.rename(root / "lost-repository")
    with owner(pg):
        assert client("--store", "default:demo", "secret", "ls") == b"TEST\n"
        result = subprocess.run([binary, "--store", "default:demo", "secret", "set", "SECOND"],
                                input=secret, cwd=fixture.checkout, env=client_env,
                                timeout=10, capture_output=True)
        assert not result.returncode
        token = json.loads(client("auth", "--name", "default", "token", "create", "client", "--preset", "client"))
        reader = root / "reader.token"
        reader.write_text(token["token"])
        assert sql("SELECT COUNT(*) FROM tensorlane.authority WHERE id LIKE 'control/grant-%'", True) != b"0"

        assert (repository / "refs/tl/runs" / initial["run_id"]).read_text().strip() == initial["git_sha"]
        fixture.succeeded(request("run", "flow.tlane:doubled"), hit=True)
        assert not fixture.wire.cut("PostgreSQL owner replacement")
        rows = request("sql", 'SELECT value FROM "flow.tlane:doubled" ORDER BY value')
        assert [r["value"] for r in rows] == [-8,6,14,24]
        assert [r["method"] for r in fixture.wire.cut("recovered query")] == ["GET"]
        # A committed WAL record is insufficient to release a new credential
        # while remote_apply is pending. The old owner must stay fenced after
        # replay resumes, irrespective of the final fate of the transaction.
        with pause_replay():
            action = [binary, "auth", "--name", "default", "token", "create", "client", "--preset", "client"]
            rejected = subprocess.run(action, env=client_env, cwd=fixture.checkout,
                                      capture_output=True, timeout=9)
            assert rejected.returncode and not rejected.stdout
        rejected = subprocess.run(action, env=client_env, cwd=fixture.checkout,
                                  capture_output=True, timeout=5)
        assert rejected.returncode and not rejected.stdout
    latest = backup("export", root / "pg-backup", settings=pg)
    assert [r["method"] for r in fixture.wire.cut("PostgreSQL verified export")] == ["HEAD", "HEAD"]
    backup("expire", root / "pg-backup", success=False, settings=pg)
    config.write_text(base)
    denied = subprocess.run([binary,"server"], cwd=root,env=server_env,capture_output=True,timeout=10)
    assert denied.returncode and b"migrated to PostgreSQL" in denied.stderr

    # Lose the host and the primary. Keep only the external bootstrap,
    # private key, certificate, vault KEK, and the expected store UUID.
    uuid = (state / "stores/demo/catalog/postgres").read_text()
    for item in ["bootstrap.token", "server.der", "key.der"]:
        (state / item).rename(root / item)
    bootstrap_path = root / "bootstrap.token"
    state.rename(root / "failed-host")
    base = (f"token_file='{bootstrap_path}'\ntls_key='{root}/key.der'\n"
            f"tls_cert='{root}/server.der'\n" + base)
    base = f"recovery_archive='{root}/pg-backup'\n" + base.replace("durability='local'", "durability='durable'")
    takeover = pg.replace("22441", "22442") + f"store='{uuid}'\n"

    def reject(settings, message):
        config.write_text(settings)
        failed = subprocess.run([binary, "server"], cwd=root, env=server_env, capture_output=True, timeout=10)
        assert failed.returncode and message in failed.stderr, failed.stderr

    reject(base, b"durable hosting requires")
    with promote(lambda: reject(base + takeover, b"synchronous streaming standby")):
        reject(base + takeover.replace(uuid, "wrong-id"), b"identity mismatch")
        reject(base.replace("/pg-backup", "/backup") + takeover, b"latest verified PostgreSQL export")
        saved = bootstrap_path.read_bytes()
        bootstrap_path.write_text(os.urandom(24).hex())
        reject(base + takeover, b"authority identity mismatch")
        bootstrap_path.write_bytes(saved)
        state.rename(root / "denied-host")
        with owner(takeover) as url:
            client("auth", "--name", "reader", "login", url, "--token-file", reader, "--ca", root / "server.der")
            assert client("--store", "default:demo", "secret", "ls") == b"SECOND\nTEST\n"
            assert not (state / "secrets.enc").exists()
            fixture.succeeded(request("run", "flow.tlane:doubled"), hit=True)
            assert not fixture.wire.cut("standby promotion and fresh host")
            rows = request("sql", 'SELECT value FROM "flow.tlane:doubled" ORDER BY value')
            assert [r["value"] for r in rows] == [-8,6,14,24]
            assert [r["method"] for r in fixture.wire.cut("failover query")] == ["GET"]
            health = request("doctor")["resources"]["recovery"]
            assert health["synchronous_replication"] and health["protected_git_refs"] >= 1
            assert health["last_verified_export"].encode() == latest
            fixture.wire.cut("doctor checks relocated owner")
