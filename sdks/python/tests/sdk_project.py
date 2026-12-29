"""Isolated Git projects shared by the SDK scenarios."""

import json
import os
from pathlib import Path
import shutil
import struct
import subprocess

import pytest

import tensorlane as tl
from tensorlane.sdk.errors import failure


@pytest.fixture
def repo(tmp_path, monkeypatch):
    root = Path(__file__).resolve().parents[3]
    binary = os.environ.get("TL_BIN") or root / "target/debug/tl"
    if not Path(binary).exists() and not shutil.which(str(binary)):
        subprocess.run(["cargo", "build", "--bin", "tl"], check=True, cwd=root)
    monkeypatch.setenv("TL_BIN", str(binary))
    monkeypatch.delenv("TL_STORE", raising=False)
    monkeypatch.delenv("TL_BRANCH", raising=False)
    path = tmp_path / "example"
    subprocess.run(["git", "init", "-q", path], check=True)
    subprocess.run([binary, "init"], cwd=path, check=True)
    return path


def pipeline(repo, language, python=None):
    if python is not None:
        (repo / "leaf.py").write_text(python)
    (repo / "flow.tlane").write_text(language)
    subprocess.run([os.environ["TL_BIN"], "check", "--codegen", "--update-lock"], cwd=repo, check=True)


def finish(run):
    """What a run did, once it succeeded."""
    done = run.wait()
    assert done["state"] == "succeeded", done
    return done


def edit_maps(repo):
    pipeline(repo, """
from "leaf.py" import magnitude, shift
external records: { key id: int, x: int, label: str }
let m = magnitude(records.x)
let n = shift(m.value)
let answer = shift(n.value)
""", """
def magnitude(x: int) -> int:
    return abs(x)

def shift(x: int) -> int:
    return x + 7
""")
    db = tl.connect(repo)
    return db, db.table("flow.tlane:records")


def test_deep_store_uses_its_own_host_socket(repo):
    from sdk_retry import invoke

    deep = repo.parent / ("δ" * 75) / "nested"
    deep.parent.mkdir()
    repo.rename(deep)
    pipeline(deep, "let rows = [41, 42]")
    socket = deep / ".tensorlane/host.sock"
    assert len(bytes(socket)) > 108
    cold = invoke(deep, "run", "flow.tlane:rows")
    assert cold["status"] == "succeeded"
    assert socket.is_socket()
    inode = socket.stat().st_ino
    rows = invoke(deep, "sql", 'SELECT value FROM "flow.tlane:rows" ORDER BY _pos')
    assert rows == [{"value": 41}, {"value": 42}]
    assert invoke(deep, "run", "flow.tlane:rows")["leases"] == 0
    assert socket.stat().st_ino == inode


def kill_isolated_host(repo):
    """Stop any background local owner serving this fixture, with no PID reuse window."""
    import select
    import signal

    cache_root = Path(os.environ.get("XDG_CACHE_HOME") or (Path.home() / ".cache")) / "tensorlane" / "owners"
    if not cache_root.is_dir():
        return
    repo_real = repo.resolve()
    tl_bin = shutil.which(os.environ["TL_BIN"])
    for record_path in cache_root.glob("*.json"):
        try:
            record = json.loads(record_path.read_text())
        except (OSError, json.JSONDecodeError):
            continue
        root = record.get("root")
        pid = record.get("pid")
        if not root or not isinstance(pid, int) or pid <= 1:
            continue
        try:
            if Path(root).resolve() != repo_real:
                continue
        except OSError:
            continue
        try:
            fd = os.pidfd_open(pid)
        except OSError:
            continue
        try:
            proc = Path("/proc") / str(pid)
            if tl_bin and not (proc / "exe").samefile(tl_bin):
                continue
            signal.pidfd_send_signal(fd, signal.SIGKILL)
            assert select.select([fd], [], [], 5)[0]
        except OSError:
            continue
        finally:
            os.close(fd)

@pytest.mark.parametrize("kind", ["unborn", "clean", "dirty"])
def test_doctor_checks_edit_source(repo, kind):
    from sdk_retry import invoke

    def git(*args):
        return subprocess.check_output(["git", *args], cwd=repo, text=True).strip()

    pipeline(repo, "external records: { key id: int }")
    if kind != "unborn":
        git("add", ".")
        git("-c", "user.email=test@localhost", "-c", "user.name=Test", "commit", "-qm", "base")
    if kind == "dirty":
        (repo / "data.txt").write_text("new input")
    invoke(repo, "edit", "flow.tlane:records", "append", stdin='{"id": 1}')
    source = git("for-each-ref", "--format=%(refname)", "refs/tl/sources")
    old = git("rev-parse", source)
    assert source.startswith("refs/tl/sources/") and "\n" not in source
    (repo / "data.txt").write_text("unrelated change")
    invoke(repo, "doctor")
    invoke(repo, "edit", "flow.tlane:records", "append", stdin='{"id": 2}')
    other = set(git("for-each-ref", "--format=%(refname)", "refs/tl/sources").splitlines()) - {source}
    current, = other
    tip = git("rev-parse", current)
    assert tip != old
    git("update-ref", current, old, tip)
    cmd = [os.environ["TL_BIN"], "doctor"]
    failed = subprocess.run(cmd, cwd=repo, capture_output=True, timeout=10)
    assert failed.returncode != 0 and b"retained Git edit" in failed.stderr, failed
    git("update-ref", "-d", current, old)
    failed = subprocess.run(cmd, cwd=repo, capture_output=True, timeout=10)
    assert failed.returncode != 0 and b"retained Git edit" in failed.stderr, failed
    git("update-ref", current, tip)
    invoke(repo, "doctor")
    report = subprocess.run([os.environ["TL_BIN"], "--json", "doctor"], cwd=repo, capture_output=True, text=True)
    assert report.returncode == 0, report
    checks = {c["name"]: c["status"] for c in json.loads(report.stdout)["checks"]}
    assert {"catalog", "protected_git", "stale_commits", "disk_headroom", "payload_access"} <= set(checks)
    assert "fail" not in checks.values() and checks["catalog"] == "ok"


def test_error_codes_map_to_distinct_exported_exceptions():
    cases = {"PlanStale": tl.PlanStale, "VersionGone": tl.VersionGone, "PermissionDenied": tl.PermissionDenied,
             "NotFound": tl.NotFound, "Definition": tl.DefinitionError, "Schema": tl.SchemaError,
             "Planning": tl.PlanningError, "Runtime": tl.ExecutionError}
    assert len(set(cases.values())) == len(cases)
    for code, error in cases.items():
        with pytest.raises(error) as raised:
            raise failure({"message": f"{code} detail", "code": code})
        assert type(raised.value) is error and raised.value.code == code and str(raised.value) == f"{code} detail"


def test_edit_file_and_directory_snapshots(repo):
    pipeline(repo, """
from "leaf.py" import lengths
external uploads: { key id: int, file: blob, model: blob? }
let sizes = lengths(uploads.file, uploads.model)
""", """
from pathlib import Path

def lengths(file: Path, model: Path | None) -> int:
    return len(file.read_bytes()) + (len((model / "nested" / "weights").read_bytes()) if model else 0)
""")
    regular = repo.parent / "sample"
    regular.write_bytes(bytes(52))
    model = repo.parent / "model"
    (model / "nested").mkdir(parents=True)
    weights = model / "nested" / "weights"
    weights.write_bytes(bytes(3))
    db = tl.connect(repo)
    uploads = db.table("flow.tlane:uploads")

    def first():
        return dict(id=1, file=db.files.put(regular), model=db.files.put(model))

    uploads.append([first(), dict(id=2, file=b"second", model=None)])

    def verify(expected):
        finish(db.run("flow.tlane:sizes"))
        assert db.sql('SELECT value FROM "flow.tlane:sizes" ORDER BY _pos').all() == [
            {"value": expected}, {"value": 6}
        ]

    regular.write_bytes(bytes(65537))
    weights.write_bytes(bytes(102400))
    verify(55)
    uploads.upsert(first())
    verify(167937)
    regular.write_bytes(bytes(7))
    weights.write_bytes(bytes(4))
    uploads.upsert(first())
    verify(11)
    (model / "nested" / "ref").symlink_to(regular)
    with pytest.raises(OSError):
        uploads.upsert(first())
    assert finish(db.run("flow.tlane:sizes"))["leases"] == 0


@pytest.mark.parametrize("kind", ["choice", "temporary", "spread"])
def test_mixed_blob_projection(repo, kind):
    projection = """
let inline = sql`SELECT small AS body FROM ${items} ORDER BY id`
let stored = sql`SELECT large AS body FROM ${items} ORDER BY id`
let chosen = [...inline, ...stored]
""" if kind == "spread" else """
let chosen = sql`
  SELECT CASE WHEN id=1 THEN small ELSE large END AS body FROM ${items} ORDER BY id
`
"""
    if kind == "temporary":
        projection = projection.replace("let chosen", "temp let chosen")
    pipeline(repo, """
from "leaf.py" import length
external items: { key id: int, small: blob, large: blob }
""" + projection + """
let sizes = length(chosen.body)
""", """
from pathlib import Path

def length(body: Path) -> int:
    return len(body.read_bytes())
""")
    db = tl.connect(repo)
    items = db.table("flow.tlane:items")
    items.append([
        dict(id=1, small=bytes(52), large=bytes(65538)),
        dict(id=2, small=b"two", large=bytes(65537)),
    ])
    expected = [52, 3, 65538, 65537] if kind == "spread" else [52, 65537]
    finish(db.run("flow.tlane:sizes"))
    assert db.sql('SELECT value FROM "flow.tlane:sizes" ORDER BY _pos').all() == [
        {"value": n} for n in expected
    ]
    assert finish(db.run("flow.tlane:sizes"))["leases"] == 0


@pytest.mark.parametrize("durable", [False, True])
def test_temporary_file_handoff(repo, durable):
    pipeline(repo, """
from "leaf.py" import create, consume, forward
temp let created = create()
let saved = forward(created.value)
let direct = consume(created.value)
let restored = consume(saved.value)
""", """
from pathlib import Path
import os

def create() -> Path:
    path = Path(os.environ["TMPDIR"]) / "scratch"
    path.write_bytes(b"prefix" + bytes(5242881) + b"suffix")
    return path

def forward(path: Path) -> Path:
    return path

def consume(path: Path) -> str:
    with path.open("rb") as source:
        first = source.read(6)
        source.seek(-6, 2)
        return (first + source.read()).decode()
""")
    db = tl.connect(repo)
    target = "flow.tlane:restored" if durable else "flow.tlane:direct"
    if durable:
        finish(db.run("flow.tlane:saved"))
        kill_isolated_host(repo)
    finish(db.run(target))
    assert db.sql(f'SELECT value FROM "{target}"').all() == [{"value": "prefixsuffix"}]
    large = [
        p for p in (repo / ".tensorlane/objects").rglob("*")
        if p.is_file() and p.stat().st_size >= 5242881
    ]
    assert len(large) == int(durable)
    kill_isolated_host(repo)
    assert finish(db.run(target))["leases"] == 0


def test_streamed_attachments_share_one_edit(repo):
    pipeline(repo, """
from "leaf.py" import contents
external originals: { key id:int, body:blob, extra:blob }
let summary = contents(originals.body, originals.extra)
""", """
from pathlib import Path

def contents(body:Path, extra:Path) -> str:
    def suffix(path):
        with path.open("rb") as stream:
            stream.seek(-1, 2)
            return stream.read().decode()
    return suffix(body) + suffix(extra)
""")
    first = repo.parent / "first"
    second = repo.parent / "second"
    for path, tail in [(first, b"a"), (second, b"b")]:
        with path.open("wb") as file:
            file.write(b"\x1e\n")
            file.seek(8 << 20)
            file.write(tail)
    db = tl.connect(repo)
    # `tl edit` reads a large file as raw bytes before the row that it belongs to.
    def row(id, body, extra):
        return json.dumps({"id": id, "body": body, "extra": extra}).encode() + b"\n"

    lines = [row(1, "MQ==", "Mg==")]
    for name, path in (b"body", first), (b"extra", second):
        lines += struct.pack("<BHQ", 0x1e, len(name), path.stat().st_size), name, path.read_bytes()
    lines += row(2, "", ""), row(3, "Mw==", "NA==")
    edited = subprocess.run([os.environ["TL_BIN"], "--json", "edit", "flow.tlane:originals", "append"],
                            cwd=repo, input=b"".join(lines), capture_output=True, check=True)
    assert json.loads(edited.stdout)["rows"] == 3
    first.unlink()
    second.unlink()
    kill_isolated_host(repo)
    finish(db.run("flow.tlane:summary"))
    assert db.sql('SELECT value FROM "flow.tlane:summary" ORDER BY _pos').all() == [
        dict(value="12"), dict(value="ab"), dict(value="34")
    ]
