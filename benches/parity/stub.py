"""The in-memory S3 endpoint (`stub/`) as a managed process, and its request records.

The endpoint runs on its own cores; the control channel is a Unix socket, so reading
counters never crosses the shaped network."""

import json
import os
import socket
import subprocess
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
BIN = ROOT / "target/parity/stub/release"
ACCESS, SECRET, REGION = "parity-access", "parity-secret", "auto"


def build() -> None:
    env = dict(os.environ, CARGO_TARGET_DIR=str(ROOT / "target/parity/stub"))
    subprocess.run(["cargo", "build", "--release", "--offline", "--quiet"],
                   cwd=Path(__file__).parent / "stub", env=env, check=True)


class Stub:
    def __init__(self, workdir: Path, cores: str, buckets: list[str], threads: int = 2):
        self.control = workdir / "stub.sock"
        self.proc = subprocess.Popen(
            ["taskset", "-c", cores, BIN / "parity-stub", "--control", str(self.control),
             "--threads", str(threads), *[a for b in buckets for a in ("--bucket", b)]],
            stdout=subprocess.PIPE, text=True)
        line = self.proc.stdout.readline()
        if not line.startswith("listening "):
            raise RuntimeError(f"stub failed to start: {line!r}")
        self.port = int(line.rsplit(":", 1)[1])
        self.endpoint = f"http://127.0.0.1:{self.port}"
        self.cores = cores

    def call(self, **request) -> dict:
        if self.proc.poll() is not None:
            raise RuntimeError(f"stub exited with status {self.proc.returncode} (negative: killed by that signal)")
        with socket.socket(socket.AF_UNIX) as s:
            s.connect(str(self.control))
            s.sendall(json.dumps(request).encode() + b"\n")
            reply = json.loads(s.makefile().readline())
        if "error" in reply:
            raise RuntimeError(f"stub {request.get('cmd')}: {reply['error']}")
        return reply

    def cut(self) -> list[dict]:
        return self.call(cmd="cut")["records"]

    def clear(self) -> None:
        self.call(cmd="clear")

    def faults(self, **config) -> None:
        self.call(cmd="faults", **config)

    def stats(self) -> dict:
        return self.call(cmd="stats")

    def stop(self) -> None:
        self.proc.kill()
        self.proc.wait()


# Operations by the HTTP method that carries them, as budgets in docs/requirements.md count them.
METHOD = {
    "get": "GET", "list": "LIST", "head": "HEAD", "head_bucket": "HEAD", "put": "PUT",
    "upload_part": "PUT", "copy": "COPY", "create_multipart": "POST", "complete_multipart": "POST",
    "abort_multipart": "DELETE", "delete": "DELETE", "delete_objects": "POST",
}


def summarize(records: list[dict]) -> dict:
    """Requests by method, bytes, retries and serial waits of one trial's records."""
    by = Counter(METHOD.get(r["op"], r["op"].upper()) for r in records)
    ops = Counter(r["op"] for r in records)
    return {
        "requests": sum(by.values()),
        "by_method": dict(by),
        "by_op": dict(ops),
        "bytes_in": sum(r["bytes_in"] for r in records),
        "bytes_out": sum(r["bytes_out"] for r in records),
        "errors": sum(r["status"] >= 400 for r in records),
        "faults": dict(Counter(r["fault"] for r in records if r["fault"])),
        "range_reads": sum(r["range"] for r in records),
        "connections": len({r["conn"] for r in records}),
        "serial_waits": serial(records),
    }


def serial(records: list[dict]) -> int:
    """Longest chain of requests where each starts after the previous answered its first byte.
    A diagnostic only: the primary latency metric is added RTTs between delay profiles."""
    best = 0
    end = -1
    for r in sorted(records, key=lambda r: r["first_byte_us"]):
        if r["start_us"] >= end:
            best += 1
            end = r["first_byte_us"]
    return best
