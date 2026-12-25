# /// script
# requires-python = ">=3.13"
# dependencies = [
#     "boto3==1.45.4",
#     "moto[s3]==5.2.7",
#     "flask==3.1.3",
#     "flask-cors==6.0.5",
#     "werkzeug==3.1.9",
# ]
# ///
"""Linux loopback S3 regression through the real launcher and Python worker.

Build tl and rs-worker, install the worker in py/.venv, or supply TL_BIN and TL_WORKER_PYTHON.
Run uv run --python 3.13 --script crates/tl/tests/host/r2/run.py against ephemeral Moto buckets."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import select
import signal
import socket
import struct
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parent))
from wire import check, controls, count, serve
from faults import concurrent_recovery, faults, multipart
from residency import residency
from mixed import mixed
from pages import alone

ROOT = Path(__file__).resolve().parents[5]
BINARY = Path(os.getenv("TL_BIN", ROOT / "target/debug/tl")).resolve()
WORKER = Path(os.getenv("TL_WORKER_PYTHON", ROOT / "py/.venv/bin/python")).absolute()
SEED = ("run", "flow.tlane:input")
TARGET = ("run", "flow.tlane:out")
QUERY = ("sql", 'SELECT _pos, _id, value FROM "flow.tlane:out" ORDER BY _pos')
VALUES = [3, 7, -4, 12]
LEAF = """
from collections.abc import Iterator
import os

def generate() -> Iterator[int]:
    assert not any(name in os.environ for name in (
        "TL_R2_ACCESS_KEY_ID", "TL_R2_SECRET_ACCESS_KEY", "TL_R2_SESSION_TOKEN",
    ))
    yield from [3, 7, -4, 12]

def twice(x: int) -> int:
    return x * 2

def add_three(x: int) -> int:
    return x + 3
"""


class Project:
    def __init__(self, path, wire, bucket, disk):
        self.wire = wire
        self.bucket = bucket
        self.checkout = path / "checkout"
        self.store = path / "active-store"
        subprocess.run(["git", "init", "-q", self.checkout], check=True)
        self.params = {} if disk else wire.env(bucket)
        self.objects = {}
        self.ids = set()
        self.home = path / "home"
        self.home.mkdir()

    def initialize(self, retain):
        self.bare("init", "init")
        (self.checkout / "leaf.py").write_text(LEAF)
        modifier = "" if retain else "temp "
        (self.checkout / "flow.tlane").write_text(
            'from "leaf.py" import generate, twice, add_three\n'
            "let input = generate()\n"
            f"{modifier}let doubled = twice(input.value)\n"
            "let out = add_three(doubled.value)\n"
        )
        self.bare("check", "check", "--update-lock", "--codegen")

    def cli(self, phase, *args, config=None, success=True, stdin=None):
        env = dict(
            PATH=os.environ["PATH"],
            HOME=str(self.home),
            TMPDIR=str(self.home),
            TL_WORKER_PYTHON=str(WORKER),
            GIT_CONFIG_NOSYSTEM="1",
            UV_OFFLINE="true",
            AWS_EC2_METADATA_DISABLED="true",
            NO_PROXY="*",
            no_proxy="*",
            AWS_SHARED_CREDENTIALS_FILE=os.devnull,
            AWS_CONFIG_FILE=os.devnull,
            RAYON_NUM_THREADS="2",
            OMP_NUM_THREADS="1",
            OPENBLAS_NUM_THREADS="1",
        )
        env.update(self.params if config is None else config)
        assert env.get("TL_R2_ENDPOINT", self.wire.endpoint) == self.wire.endpoint
        store = [] if args[0] in ("init", "check") else ["--store", str(self.store)]
        proc = subprocess.run(
            [BINARY, "--json", *store, *args],
            cwd=self.checkout,
            input=stdin,
            env=env,
            capture_output=True,
            timeout=35,
        )
        events = self.wire.cut(phase)
        self.wire.verify_safe(proc.stdout + proc.stderr)
        assert (proc.returncode == 0) == success, (phase, proc.returncode)
        response = json.loads(proc.stdout) if proc.stdout else None
        return events, response

    def bare(self, phase, *args):
        data, value = self.cli(phase, *args)
        count(data)
        return value

    def succeeded(self, value, hit=False):
        assert value["status"] == "succeeded"
        for field in ("commit", "run_id", "git_sha"):
            assert value[field] and value[field] not in self.ids
            self.ids.add(value[field])
        if hit:
            assert value["leases"] == 0 and value["completed_rows"] == 0
        else:
            assert value["leases"] > 0

    def seed(self):
        data, value = self.cli("seed", *SEED)
        self.succeeded(value)
        count(data, put=1 if self.params else 0)
        check(data, self.bucket, self.objects)
        return value["commit"]

    def branch(self):
        head, = self.bare("branch", "branch")
        assert head["name"] == "main"
        return head["commit"]

    def hit(self, phase):
        value = self.bare(phase, *TARGET)
        self.succeeded(value, hit=True)
        assert self.branch() == value["commit"]

    def read(self):
        data, rows = self.cli("download", *QUERY)
        count(data, get=1)
        check(data, self.bucket, self.objects)
        assert [(r["_pos"], r["value"]) for r in rows] == [(i, 2 * x + 3) for i, x in enumerate(VALUES)]
        assert len({r["_id"] for r in rows}) == len(VALUES)
        return data[0]

    def displace(self, request, *args):
        key = request["path"].split("/", 2)[2]
        new = self.wire.client.put_object(Bucket=self.bucket, Key=key, Body=b"different-generation")
        assert self.objects[key] != new["ETag"]
        result, = self.wire.cut("replace generation from Boto3")
        assert result["status"] == 200 and result["method"] == "PUT"
        events, _ = self.cli("stale generation", *args, success=False)
        count(events, get=1)
        read, = events
        assert read["path"] == request["path"] and read["status"] == 412
        assert read["match"] == request["etag"]

    def verify_files(self):
        for file in self.store.rglob("*"):
            if file.is_file() and not file.is_symlink():
                self.wire.verify_safe(file.read_bytes())
                if self.params and "objects" in file.relative_to(self.store).parts:
                    assert "user.tl_key" not in os.listxattr(file), "unexpected local payload"

    @contextmanager
    def connect(self):
        with socket.socket(socket.AF_UNIX) as link:
            directory = os.open(self.store, os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                link.settimeout(4)
                link.connect(f"/proc/self/fd/{directory}/host.sock")
            finally:
                os.close(directory)
            yield link

    def stop(self, required=True):
        """Signal only this fixture's owner. Pin the verified process by pidfd."""
        if not (self.store / "host.sock").is_socket():
            assert not required, "missing active owner"
            return
        try:
            with self.connect() as link:
                peer = link.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
        except ConnectionRefusedError:
            if required:
                raise
            return
        pid, uid, _ = struct.unpack("3i", peer)
        fd = os.pidfd_open(pid)
        try:
            process = Path("/proc") / str(pid)
            if (uid != os.getuid() or pid <= 1 or not (process / "exe").samefile(BINARY)
                    or not (process / "cwd").samefile(self.checkout)):
                raise RuntimeError("unrecognized test owner")
            signal.pidfd_send_signal(fd, signal.SIGKILL)
            assert select.select([fd], [], [], 5)[0]
        finally:
            os.close(fd)


@contextmanager
def project(wire, retain=False, new=True, disk=False):
    with tempfile.TemporaryDirectory(prefix="tl-s3-") as directory:
        test = Project(Path(directory), wire, wire.bucket(new), disk)
        try:
            test.initialize(retain)
            yield test
        finally:
            test.stop(required=False)
            test.verify_files()
            count(wire.cut("shutdown"))


def compute(wire, retain):
    with project(wire, retain) as p:
        p.seed()
        p.stop()
        p.bare("cold plan", "plan", "flow.tlane:out")
        data, value = p.cli("retained" if retain else "temporary", *TARGET)
        p.succeeded(value)
        check(data, p.bucket, p.objects)
        count(data, get=1, put=2 if retain else 1)
        p.hit("warm")
        p.stop()
        p.hit("restart warm")
        saved = p.branch()
        p.stop()
        received = p.read()
        p.stop()
        p.displace(received, *QUERY)
        assert p.branch() == saved


def stale_input(wire):
    with project(wire) as p:
        initial = p.seed()
        p.stop()
        data, result = p.cli("read input", "sql", 'SELECT value FROM "flow.tlane:input" ORDER BY _pos')
        count(data, get=1)
        check(data, p.bucket, p.objects)
        assert [x["value"] for x in result] == VALUES
        p.stop()
        p.displace(data[0], *TARGET)
        assert p.branch() == initial


def missing_bucket(wire):
    with project(wire, new=False) as p:
        events, _ = p.cli("absent bucket", *SEED, success=False)
        event, = events
        assert event["method"] == "PUT" and event["status"] == 404
        assert not p.bare("failed branch", "branch")


def reattach(wire):
    # Disconnect during the host preface. A new CLI must be able to
    # complete the real version negotiation and attach to the same owner.
    with project(wire) as p:
        initial = p.seed()
        before = (p.store / "host.sock").stat()
        with p.connect() as link:
            assert link.recv(1)
        assert p.branch() == initial
        started = p.bare("detach hit", *SEED, "--detach")
        rid = started["run_id"]
        wrong = dict(p.params, TL_R2_BUCKET=wire.bucket())
        attempts, _ = p.cli("wrong location", "status", rid, config=wrong, success=False)
        count(attempts)
        done = p.bare("reattach", "wait", rid, "--timeout", "8s")
        p.succeeded(done, hit=True)
        assert p.branch() == done["commit"]
        assert before.st_ino == (p.store / "host.sock").stat().st_ino
        assert (p.store / "host.lock").stat().st_size == 0


def credentials_only(wire):
    # No location has been selected. A fresh store must never silently
    # become a filesystem store because only credentials were passed.
    with project(wire) as p:
        names = ("TL_R2_ACCESS_KEY_ID", "TL_R2_SECRET_ACCESS_KEY")
        params = {name: p.params[name] for name in names}
        events, _ = p.cli("no location", *SEED, config=params, success=False)
        count(events)
        assert not p.bare("after rejected setup", "branch")
        p.seed()
        events, _ = p.cli("no active location", *TARGET, config=params, success=False)
        count(events)


def mismatch(wire, mode):
    with project(wire, disk=mode == "disk") as p:
        initial = p.seed()
        if mode not in ("live bucket", "live empty"):
            p.stop()
        params = dict(p.params)
        if mode in ("live bucket", "bucket"):
            params["TL_R2_BUCKET"] = wire.bucket()
        elif mode == "disk":
            params = wire.env(p.bucket)
        elif mode in ("live empty", "empty"):
            params.clear()
        else:
            del params["TL_R2_" + mode]
        events, _ = p.cli("mismatch " + mode, *TARGET, config=params, success=False)
        count(events)
        assert p.branch() == initial


def diagnose(wire):
    with project(wire, new=False) as p:
        events, _ = p.cli("doctor absent bucket", "doctor", success=False)
        event, = events
        assert (event["method"], event["status"]) == ("GET", 404)
        assert not p.bare("still empty", "branch")
    for disk in (True, False):
        with project(wire, disk=disk) as p:
            for populated in (False, True):
                if populated:
                    events, result = p.cli("doctor seed", *SEED)
                    p.succeeded(result)
                    count(events, put=0 if disk else 1)
                events, state = p.cli("doctor", "doctor")
                assert state["free_disk_bytes"] > 0 and not state["write_tested"]
                assert state["catalog"] == str(p.store)
                health = state["resources"]["health"]
                assert health["owner_term"] > 0
                if disk:
                    count(events)
                    assert state["provider"] == "local" and state["bucket"] is None
                else:
                    assert state["provider"] == "r2" and state["bucket"] == p.bucket
                    event, = events
                    assert (event["method"], event["status"]) == ("GET", 200)
                    assert event["params"] == [
                        ("list-type", "2"), ("max-keys", "1"), ("prefix", health["store"] + "/")
                    ]
            saved = p.branch()
            lock = p.store / "host.lock"
            backup = lock.with_suffix(".held")
            lock.rename(backup)
            try:
                lock.touch(mode=0o600)
                events, _ = p.cli("doctor unlocked", "doctor", success=False)
                count(events)
            finally:
                backup.replace(lock)
            assert p.branch() == saved

def main():
    if not __debug__:
        raise RuntimeError("test assertions must be enabled")
    assert BINARY.is_file() and WORKER.is_file()
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from hosted import exercise
    from offline import offline
    os.environ["TL_WORKER_PYTHON"] = str(WORKER)
    with serve() as wire:
        if sys.argv[1:] == ["--postgres"]:
            from postgres import exercise as migration
            with project(wire, retain=True) as fixture:
                migration(fixture, BINARY, WORKER)
            return print("Replicated PostgreSQL migration passed")
        if sys.argv[1:] == ["--pages"]: return alone(wire, project, BINARY)
        with project(wire, retain=True) as fixture, tempfile.TemporaryDirectory() as root:
            exercise(Path(root), str(BINARY), fixture)
        if sys.argv[1:] == ["--hosted"]:
            return print("Authenticated hosted loopback checks passed")
        offline(wire, project, BINARY)
        mixed(wire, project)
        controls(wire)
        diagnose(wire)
        compute(wire, False)
        stale_input(wire)
        missing_bucket(wire)
        reattach(wire)
        credentials_only(wire)
        for mode in ("bucket", "live bucket", "empty", "live empty", "disk", "BUCKET", "SECRET_ACCESS_KEY"):
            mismatch(wire, mode)
        compute(wire, True)
        faults(wire, project, TARGET, VALUES)
        concurrent_recovery(wire, project, SEED)
        multipart(wire, project, SEED)
        residency(wire, project, VALUES)
    print("S3 loopback checks passed")

if __name__ == "__main__":
    main()
