"""A named secret is resolved for the embedded worker and stays out of diagnostics and logs."""
import os
import subprocess

from sdk_project import pipeline, repo
from sdk_retry import invoke


def test_private_injection_and_rotation(repo, monkeypatch):
    key = repo.parent / "test.key"
    key.write_bytes(os.urandom(32))
    key.chmod(0o600)
    monkeypatch.setenv("HOME", str(repo.parent))
    monkeypatch.setenv("TL_KEK_FILE", str(key))
    monkeypatch.setenv("TL_WORKER_LOGS", "1")
    pipeline(repo, """
from "leaf.py" import length, fail
let token = secret("TEST")
let data = [1]
let result = length(data.value,token)
let bad = fail(data.value,token)
""", """
def length(x: int, token: str) -> int:
    print(token)
    return x + len(token)

def fail(x: int, token: str) -> int:
    raise ValueError(f"value: {token}")
""")
    target = "flow.tlane:result"
    command = [os.environ["TL_BIN"], "secret", "set", "TEST"]
    hashes = []
    for value in ("private-fixture", "rotated-fixture-longer"):
        result = subprocess.run(command, cwd=repo, input=value, capture_output=True, text=True, check=True)
        assert not result.stdout and not result.stderr
        assert invoke(repo, "secret", "ls") == ["TEST"]
        hashes.append(invoke(repo, "plan", target)["plan_hash"])
    assert hashes[0] == hashes[1]
    result = invoke(repo, "run", target)
    assert result["status"] == "succeeded"
    # The operation prints its secret: the line is recorded with the value redacted.
    logs = invoke(repo, "sql", "SELECT line FROM logs")
    assert [row["line"] for row in logs] == ["[secret]"], logs
    rows = invoke(repo, "sql", 'SELECT value FROM "flow.tlane:result"')
    assert rows == [{"value": len(value) + 1}]
    value = "new-fixture"
    subprocess.run(command, cwd=repo, input=value, capture_output=True, text=True, check=True)
    assert invoke(repo, "run", target)["status"] == "succeeded"
    assert invoke(repo, "sql", 'SELECT value FROM "flow.tlane:result"') == [{"value": len(value) + 1}]
    failure = invoke(repo, "run", "flow.tlane:bad", status=1)
    assert value not in str(failure)
    assert value not in str(invoke(repo, "status", failure["run_id"]))
    assert value not in str(invoke(repo, "sql", "SELECT * FROM errors"))
    assert value not in str(invoke(repo, "sql", "SELECT * FROM logs"))
    invoke(repo, "secret", "rm", "TEST")
    assert invoke(repo, "secret", "ls") == []
    missing = invoke(repo, "run", "flow.tlane:bad", status=1)
    assert "missing declared secret" in str(missing)


def test_doctor_checks_vault_without_disclosing_names_or_values(repo, monkeypatch):
    key = repo.parent / "doctor.key"
    key.write_bytes(os.urandom(32))
    key.chmod(0o600)
    monkeypatch.setenv("HOME", str(repo.parent))
    monkeypatch.setenv("TL_KEK_FILE", str(key))
    command = [os.environ["TL_BIN"], "secret", "set", "PRIVATE_NAME"]
    subprocess.run(command, cwd=repo, input="private-value", text=True, check=True)
    before = invoke(repo, "doctor")
    key.write_bytes(os.urandom(32))
    failure = invoke(repo, "doctor", status=1)
    assert before["resources"]["nodes"] and failure["code"] == "PermissionDenied"
    for diagnostic in (before, failure):
        assert "PRIVATE_NAME" not in str(diagnostic) and "private-value" not in str(diagnostic)


def test_actor_secret_checkpoint_continuity_and_rotation(repo, monkeypatch):
    key = repo.parent / "actor.key"
    key.write_bytes(os.urandom(32))
    key.chmod(0o600)
    monkeypatch.setenv("HOME", str(repo.parent))
    monkeypatch.setenv("TL_KEK_FILE", str(key))
    monkeypatch.setenv("TL_WORKER_LOGS", "1")
    pipeline(repo, """
from "leaf.py" import Private
let token = secret("TOKEN")
actor counter = Private(token=token)
let nums = [1,2]
let first = counter(nums.value)
let second = counter(nums.value)
""", """
class Private:
    def __init__(self, token: str):
        self.token = token
        self.n = 0

    def __call__(self, x: int) -> int:
        print(self.token)
        self.n += x
        return self.n + len(self.token)
""")
    for secret in ("actor-credential-fixture", "rotated-actor-fixture-value"):
        subprocess.run([os.environ["TL_BIN"], "secret", "set", "TOKEN"],
                       cwd=repo, input=secret, text=True, check=True)
        status = invoke(repo, "run", "flow.tlane", "first", "second")
        assert status["status"] == "succeeded", status
        logs = invoke(repo, "sql", "SELECT line FROM logs")
        assert logs and secret not in str(logs), logs
        rows = invoke(repo, "sql", 'SELECT value FROM "flow.tlane:second" ORDER BY _pos')
        assert [row["value"] for row in rows] == [len(secret) + 4, len(secret) + 6]
        for path in (repo / ".tensorlane").rglob("*"):
            if path.is_file():
                assert secret.encode() not in path.read_bytes()


def test_key_encryption_provider_selection_fails_closed(repo, monkeypatch):
    key = repo.parent / "private.key"
    key.write_bytes(os.urandom(32))
    key.chmod(0o600)
    monkeypatch.setenv("HOME", str(repo.parent))
    monkeypatch.setenv("TL_KEK_FILE", str(key))
    monkeypatch.setenv("TL_KEK_KEYRING", "private-test")
    assert "select one" in str(invoke(repo, "secret", "ls", status=1))
    monkeypatch.delenv("TL_KEK_FILE")
    monkeypatch.setenv("TL_KEK_KEYRING", "invalid/profile")
    assert "invalid Secret Service profile" in str(invoke(repo, "secret", "ls", status=1))


def test_private_actor_rpc_diagnostics_and_journal(repo, monkeypatch):
    import pytest
    from actor_handles import Handle

    key = repo.parent / "rpc.key"
    key.write_bytes(os.urandom(32))
    key.chmod(0o600)
    monkeypatch.setenv("HOME", str(repo.parent))
    monkeypatch.setenv("TL_KEK_FILE", str(key))
    pipeline(repo, """
from "leaf.py" import Private
let token = secret("TOKEN")
actor counter = Private(token=token)
""", """
class Private:
    def __init__(self, token: str):
        self.token = token

    def length(self) -> int:
        return len(self.token)

    def check(self, candidate: str) -> bool:
        return candidate == self.token

    def reject(self) -> int:
        raise ValueError(self.token)
""")
    secret = "local-private-actor-journal"
    subprocess.run([os.environ["TL_BIN"], "secret", "set", "TOKEN"],
                   cwd=repo, input=secret, text=True, check=True)
    with Handle(repo, "counter") as handle:
        assert handle.length().result(10) == len(secret)
        assert handle.check(secret).result(10)
        with pytest.raises(RuntimeError, match="actor call with secret failed") as err:
            handle.reject().result(10)
        assert secret not in str(err.value)
    for path in (repo / ".tensorlane").rglob("*"):
        if path.is_file():
            assert secret.encode() not in path.read_bytes()


def test_missing_secret_rejected_before_dispatch_within_one_second(repo, monkeypatch):
    import time

    key = repo.parent / "preflight.key"
    key.write_bytes(os.urandom(32))
    key.chmod(0o600)
    monkeypatch.setenv("HOME", str(repo.parent))
    monkeypatch.setenv("TL_KEK_FILE", str(key))
    marker = repo.parent / "dispatched"
    pipeline(repo, """
from "leaf.py" import touch
let token = secret("ABSENT")
let data = [1]
let result = touch(data.value, token)
""", f"""
def touch(x: int, token: str) -> int:
    open({str(marker)!r}, "w").close()
    return x
""")
    subprocess.run([os.environ["TL_BIN"], "secret", "set", "OTHER"],
                   cwd=repo, input="unrelated", text=True, check=True)
    # Warm the detached host so the budget measures preflight, not startup.
    invoke(repo, "plan", "flow.tlane:result")
    jobs = invoke(repo, "sql", "SELECT id FROM jobs")
    started = time.monotonic()
    failure = invoke(repo, "run", "flow.tlane:result", status=1)
    assert time.monotonic() - started < 1.0
    assert "missing declared secret" in str(failure) and "unrelated" not in str(failure)
    assert not marker.exists()
    assert invoke(repo, "sql", "SELECT id FROM jobs") == jobs


def test_nosecrets_leaves_secret_bearing_operations_unlogged(repo, monkeypatch):
    key = repo.parent / "quiet.key"
    key.write_bytes(os.urandom(32))
    key.chmod(0o600)
    monkeypatch.setenv("HOME", str(repo.parent))
    monkeypatch.setenv("TL_KEK_FILE", str(key))
    monkeypatch.setenv("TL_WORKER_LOGS", "nosecrets")
    pipeline(repo, """
from "leaf.py" import length, shout
let token = secret("TEST")
let data = [1]
let result = length(data.value,token)
let loud = shout(data.value)
""", """
def length(x: int, token: str) -> int:
    print(token)
    return x + len(token)

def shout(x: int) -> int:
    print("public line")
    return x
""")
    subprocess.run([os.environ["TL_BIN"], "secret", "set", "TEST"], cwd=repo, input="quiet-fixture",
                   capture_output=True, text=True, check=True)
    assert invoke(repo, "run", "flow.tlane", "result", "loud")["status"] == "succeeded"
    logs = invoke(repo, "sql", "SELECT line FROM logs")
    assert [row["line"] for row in logs] == ["public line"], logs
