"""A worker process (`python -m fieldgraph.worker`): speaks FGP to its node runtime and
calls user functions through the same worker loop the in-process runtime uses. It never
talks to the coordinator; blobs, secrets and logs go through the node."""

from __future__ import annotations

import json
import os
import pathlib
import socket
import sys
import tarfile
import traceback
from typing import Any

import cloudpickle
import pyarrow as pa

from fieldgraph import _native
from fieldgraph.worker.inprocess import InProcessWorker


class _NodeServices:
    """What the worker loop asks of its project (call sites, blobs, secrets), answered by
    the node runtime."""

    def __init__(self, link: Any):
        self.link = link
        self._nodes: dict[str, Any] = {}
        self._runtime = self

    def secret(self, name: str) -> str | None:
        return json.loads(self.link.request("secret", json.dumps({"name": name})))

    def blob_path(self, h: str) -> str:
        return self.link.fetch(h)

    def put_blob(self, path: str) -> str:
        return json.loads(self.link.request("put_blob", json.dumps({"path": str(path)})))


def _cache_dir() -> pathlib.Path:
    base = pathlib.Path(os.environ.get("XDG_CACHE_HOME", pathlib.Path.home() / ".cache"))
    return base / "fieldgraph" / "bundles"


class _Code:
    """Import paths and call sites of the jobs this process serves."""

    def __init__(self, services: _NodeServices):
        self.services = services
        self.entries: dict[str, dict[str, Any]] = {}
        self.jobs: dict[str, str] = {}
        self.paths: set[str] = set()

    def use(self, job: str) -> None:
        """Make the call sites of `job` the ones the worker loop looks up."""
        self.services._nodes = self.entries.get(self.jobs.get(job, ""), {})

    def load(self, assign: dict[str, Any]) -> None:
        where = json.loads(assign["workdir"]) if assign.get("workdir") else None
        if where is not None:
            if where["local"]:
                paths = where["paths"]
            else:
                bundle = assign["bundle"]
                dest = _cache_dir() / bundle
                if not (dest / ".fg-unpacked").exists():
                    tmp = dest.with_name(f"{bundle}.tmp{os.getpid()}")
                    with tarfile.open(self.services.blob_path(bundle)) as tar:
                        tar.extractall(tmp, filter="data")
                    (tmp / ".fg-unpacked").touch()
                    try:
                        tmp.replace(dest)
                    except OSError:  # another process unpacked it first
                        pass
                root = pathlib.Path(where["root"])
                paths = [
                    str(dest / pathlib.Path(p).relative_to(root))
                    for p in where["paths"]
                    if pathlib.Path(p).is_relative_to(root)
                ]
            for p in reversed(paths):
                if p not in self.paths:
                    sys.path.insert(0, p)
                    self.paths.add(p)
        entry = assign["entry"]
        if entry and entry not in self.entries:
            with open(self.services.blob_path(entry), "rb") as f:
                self.entries[entry] = cloudpickle.load(f)
        self.jobs[assign["job"]] = entry


def _errors(errors: list[tuple[int, int, str, str, str, bool]]) -> list[dict[str, Any]]:
    return [
        {"row": r, "attempt": a, "error_type": t, "message": m, "traceback": tb, "out_of_memory": oom}
        for r, a, t, m, tb, oom in errors
    ]


def main() -> None:
    worker_name = os.environ.get("FG_WORKER_NAME", "default")
    host = os.environ.get("FG_HOST_ID") or socket.gethostname()
    link = _native.WorkerLink(
        os.environ["FG_NODE_SOCKET"],
        os.environ["FG_PROJECT"],
        worker_name,
        os.environ.get("FG_WORKER_TOKEN"),
        host,
        [],
    )
    services = _NodeServices(link)
    worker = InProcessWorker(services)  # type: ignore[arg-type]
    worker.name = f"{worker_name}@{host}:{os.getpid()}"
    code = _Code(services)
    calls: dict[int, Any] = {}

    def logs_out(job: str, op: str, logs: list[tuple[str, str]]) -> None:
        for stream, line in logs:
            link.send(json.dumps({"type": "Log", "job": job, "op": op, "stream": stream, "line": line}))

    while True:
        got = link.recv()
        if got is None:
            return
        header, body = got
        m = json.loads(header)
        kind = m["type"]
        seq = m.get("seq", 0)
        try:
            if kind == "Assign":
                code.load(m)
                # A class op loads once per process, when the process first serves it.
                code.use(m["job"])
                for site in services._nodes.values():
                    if site.op.name == m["op"] and site.op._is_class:
                        worker._callable(site)
            elif kind == "Batch":
                job, node, op, mode = m["job"], m["node"], m["op"], m["mode"]
                code.use(job)
                link.running(job)
                try:
                    if mode == "rows":
                        values, errors, logs, _ = worker.call_rows(job, node, op, body)
                        logs_out(job, op, logs)
                        link.send(
                            json.dumps(
                                {
                                    "type": "Result",
                                    "seq": seq,
                                    "errors": _errors(errors),
                                    "worker": worker.name,
                                }
                            ),
                            values,
                        )
                    elif mode == "expand":
                        rows, errors, logs = worker.call_expand(job, node, op, body)
                        logs_out(job, op, logs)
                        link.send(
                            json.dumps(
                                {
                                    "type": "Result",
                                    "seq": seq,
                                    "errors": _errors(errors),
                                    "worker": worker.name,
                                }
                            ),
                            rows,
                        )
                    elif mode == "costs":
                        costs = worker.call_costs(job, node, op, body)
                        link.send(
                            json.dumps({"type": "Result", "seq": seq, "errors": [], "worker": worker.name}),
                            pa.RecordBatch.from_pydict({"cost": pa.array(costs, pa.float64())}),
                        )
                    else:
                        calls[seq] = (job, op, worker.start_source(job, node, op))
                        link.send(
                            json.dumps({"type": "Result", "seq": seq, "errors": [], "worker": worker.name})
                        )
                finally:
                    link.running(None)
            elif kind == "Read":
                call = m["call"]
                job, op, run = calls[call]
                if m["max_rows"] == 0:
                    run.close()
                    del calls[call]
                    link.send(json.dumps({"type": "Return", "seq": seq, "call": call, "errors": []}))
                    continue
                code.use(job)
                link.running(job)
                try:
                    chunk = run.next_chunk()
                finally:
                    link.running(None)
                if chunk is None:
                    del calls[call]
                    link.send(
                        json.dumps({"type": "Return", "seq": seq, "call": call, "errors": []}), run.result()
                    )
                else:
                    rows, errors, logs = chunk
                    logs_out(job, op, logs)
                    link.send(
                        json.dumps({"type": "Yield", "seq": seq, "call": call, "errors": _errors(errors)}),
                        rows,
                    )
        except Exception as e:  # noqa: BLE001 - reported to the node, which retries or records it
            if kind == "Assign":
                print(f"fieldgraph worker: cannot load job code: {e}", file=sys.stderr)
                continue
            link.send(
                json.dumps({"type": "Error", "seq": seq, "kind": "Worker", "message": traceback.format_exc()})
            )
