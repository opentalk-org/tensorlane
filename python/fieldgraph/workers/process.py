"""A worker process (`python -m fieldgraph.workers`): speaks FGP to its node runtime and
calls user functions through the same worker loop the in-process runtime uses. It never
talks to the coordinator; blobs, secrets and logs go through the node."""

from __future__ import annotations

import json
import os
import pathlib
import pickle
import queue
import socket
import sys
import tarfile
import threading
import traceback
from typing import Any

import pyarrow as pa

from fieldgraph import _native
from fieldgraph.tables import codec, tensors
from fieldgraph.workers.bundle import load_sites
from fieldgraph.workers.inprocess import InProcessWorker, _rank_env, capture_fds


class _NodeServices:
    """What the worker loop asks of its project (call sites, blobs, secrets), answered by
    the node runtime."""

    def __init__(self, link: Any):
        self.link = link
        self._current = threading.local()
        self._runtime = self

    @property
    def _nodes(self) -> dict[str, Any]:
        """Call sites of the job this thread works for."""
        return getattr(self._current, "nodes", {})

    def _sites(self, job: str) -> dict[str, Any]:
        """Call sites of `job`: this thread's, as `_Code.use(job)` set them."""
        return self._nodes

    def secret(self, name: str) -> str | None:
        return json.loads(self.link.request("secret", json.dumps({"name": name})))

    def blob_path(self, h: str) -> str:
        return self.link.fetch(h)

    def put_blob(self, path: str) -> str:
        return json.loads(self.link.request("put_blob", json.dumps({"path": str(path)})))

    def get(self, ref: Any) -> Any:
        """The committed value of a `Value` argument (what `p.get` gives the client)."""
        path = json.loads(self.link.request("value", json.dumps({"key_base": ref._node.key_base})))
        if path is None:
            raise LookupError(f"{ref!r} has not been computed (run the call that produces it first)")
        with open(path, "rb") as f:
            batch = pa.ipc.open_stream(f.read()).read_all().to_batches()[0]
        value = codec.decode(batch.column(0), batch.schema.field(0), self.blob_path)[0]
        for name in ref._fields:
            value = value[name] if isinstance(value, dict) else getattr(value, name)
        return value


def _cache_dir() -> pathlib.Path:
    base = pathlib.Path(os.environ.get("XDG_CACHE_HOME", pathlib.Path.home() / ".cache"))
    return base / "fieldgraph" / "bundles"


class _NodeEnvUnpickler(pickle.Unpickler):
    """Call sites on a host with a policy (design §6): every function and class they name is
    imported from the node's own env. Code shipped by value and modules that run commands
    or reach other objects' globals are refused."""

    DENIED = (
        "cloudpickle",
        "os",
        "posix",
        "nt",
        "subprocess",
        "sys",
        "importlib",
        "shutil",
        "socket",
        "ctypes",
        "pickle",
        "_pickle",
        "marshal",
        "types",
        "code",
        "codeop",
        "runpy",
        "pty",
        "multiprocessing",
        "io",
        "_io",
        "builtins",
        "operator",
        "functools",
    )
    BUILTINS = {
        "set",
        "frozenset",
        "object",
        "list",
        "dict",
        "tuple",
        "bytearray",
        "bytes",
        "complex",
        "slice",
        "range",
        "bool",
        "int",
        "float",
        "str",
    }

    def find_class(self, module: str, name: str) -> Any:
        if module == "builtins" and name in self.BUILTINS:
            return super().find_class(module, name)
        if module.split(".")[0] in self.DENIED:
            raise pickle.UnpicklingError(
                f"this host's policy runs code from its own env only: {module}.{name} is refused "
                "(define the op in a package installed on the host, not in the client script)"
            )
        return super().find_class(module, name)


class _Code:
    """Import paths and call sites of the jobs this process serves."""

    def __init__(self, services: _NodeServices):
        self.services = services
        self.entries: dict[str, dict[str, Any]] = {}
        self.jobs: dict[str, str] = {}
        self.paths: set[str] = set()
        self.refused: dict[str, str] = {}

    def use(self, job: str) -> None:
        """Make the call sites of `job` the ones this thread's worker loop looks up."""
        if job in self.refused:
            raise RuntimeError(f"cannot load the code of job {job}: {self.refused[job]}")
        self.services._current.nodes = self.entries.get(self.jobs.get(job, ""), {})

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
                try:
                    self.entries[entry] = load_sites(
                        f, _NodeEnvUnpickler if os.environ.get("FG_HOST_POLICY") else pickle.Unpickler
                    )
                except Exception as e:  # every batch of the job reports it
                    self.refused[assign["job"]] = str(e)
                    raise
        self.jobs[assign["job"]] = entry


class _LinkFeed:
    """Stream parameters of a call, read from the node runtime (`Read` / `Rows`)."""

    def __init__(self, link: Any, call: int):
        self.link, self.call = link, call

    def read(self, param: str, pass_: int, offset: int) -> Any:
        return self.link.read(self.call, param, pass_, offset)


def _part(batch: Any, name: str) -> Any:
    """One part of a `Stream` batch body (a struct column) as a reader, or None."""
    if name not in batch.schema.names:
        return None
    one = pa.RecordBatch.from_struct_array(batch.column(name).combine_chunks())
    return pa.RecordBatchReader.from_batches(one.schema, [one])


def _errors(errors: list[tuple[int, int, str, str, str, bool]]) -> list[dict[str, Any]]:
    return [
        {"row": r, "attempt": a, "error_type": t, "message": m, "traceback": tb, "out_of_memory": oom}
        for r, a, t, m, tb, oom in errors
    ]


def _restart_required(errors: list[tuple[int, int, str, str, str, bool]]) -> bool:
    return any(
        oom
        or any(
            marker in message.lower()
            for marker in ("illegal memory access", "device-side assert", "context is destroyed")
        )
        for _, _, _, message, _, oom in errors
    )


class _Calls:
    """Generator calls of this process, each in its own thread: a call blocked reading a
    stream another call of this process produces never stops that call."""

    def __init__(self, link: Any, code: _Code, logs_out: Any):
        self.link, self.code, self.logs_out = link, code, logs_out
        self.queues: dict[int, queue.Queue] = {}
        self.lock = threading.Lock()

    def start(self, call: int, job: str, op: str, run: Any) -> None:
        q: queue.Queue = queue.Queue()
        with self.lock:
            self.queues[call] = q
        threading.Thread(target=self._serve, args=(call, job, op, run, q), daemon=True).start()

    def read(self, call: int, seq: int, max_rows: int) -> None:
        with self.lock:
            q = self.queues.get(call)
            if q is not None:
                q.put((seq, max_rows))
                return
        if max_rows != 0:
            raise KeyError(f"no running call {call}")
        # Closing a call that already ended (its stream reads were ended to replace it).
        self._closed(call, seq)

    def _closed(self, call: int, seq: int) -> None:
        self.link.send(json.dumps({"type": "Return", "seq": seq, "call": call, "errors": []}))

    def _serve(self, call: int, job: str, op: str, run: Any, q: queue.Queue) -> None:
        link = self.link
        while True:
            seq, max_rows = q.get()
            try:
                if max_rows == 0:
                    run.close()
                    self._closed(call, seq)
                    break
                self.code.use(job)
                chunk = run.next_chunk()
                if chunk is None:
                    link.send(
                        json.dumps({"type": "Return", "seq": seq, "call": call, "errors": []}), run.result()
                    )
                    break
                rows, errors, logs, *positions = chunk
                self.logs_out(job, op, logs)
                header = {"type": "Yield", "seq": seq, "call": call, "errors": _errors(errors)}
                if positions:
                    header["positions"] = positions[0]
                link.send(json.dumps(header), rows, tensors.take_shared())
            except Exception:  # noqa: BLE001 - reported to the node
                link.send(
                    json.dumps(
                        {"type": "Error", "seq": seq, "kind": "Worker", "message": traceback.format_exc()}
                    )
                )
                break
        with self.lock:
            self.queues.pop(call, None)
        # Requests queued behind the call's end (a close after its last chunk) still get
        # their answer: the node waits for it.
        while not q.empty():
            seq, _ = q.get_nowait()
            self._closed(call, seq)


def main() -> None:
    tensors.PROCESS_WORKER = True
    capture_fds()
    worker_name = os.environ.get("FG_WORKER_NAME", "default")
    host = os.environ.get("FG_HOST_ID") or socket.gethostname()
    # A worker started by hand on another machine (`fg worker start --connect fg://`) dials the
    # node's data port with its certificate; one the node starts, its Unix socket.
    identity = os.environ.pop("FG_WORKER_IDENTITY", None)
    link = _native.WorkerLink(
        os.environ["FG_NODE_ADDRESS"] if identity else os.environ["FG_NODE_SOCKET"],
        os.environ["FG_PROJECT"],
        worker_name,
        os.environ.get("FG_WORKER_TOKEN"),
        host,
        json.loads(os.environ.get("FG_WORKER_OPS", "[]")),
        os.environ.get("FG_WORKER_RESOURCES"),
        identity,
    )
    services = _NodeServices(link)
    worker = InProcessWorker(services)  # type: ignore[arg-type]
    worker.name = f"{worker_name}@{host}:{os.getpid()}"
    code = _Code(services)

    def logs_out(job: str, op: str, logs: list[tuple[str, str]]) -> None:
        for stream, line in logs:
            link.send(json.dumps({"type": "Log", "job": job, "op": op, "stream": stream, "line": line}))

    calls = _Calls(link, code, logs_out)
    batches: queue.Queue = queue.Queue()

    def result(seq: int, errors: list, body: Any = None, seconds: float | None = None) -> None:
        msg = {
            "type": "Result",
            "seq": seq,
            "errors": _errors(errors),
            "worker": worker.name,
            "seconds": seconds,
        }
        link.send(json.dumps(msg), body, tensors.take_shared())

    def run_batches() -> None:
        """Per-row batches, one at a time (the node sends the next after this Result)."""
        while True:
            m, body = batches.get()
            seq, job, node, op, mode = m["seq"], m["job"], m["node"], m["op"], m["mode"]
            try:
                code.use(job)
                link.running(job)
                feed = _LinkFeed(link, seq) if m.get("feed") else None
                if mode == "rows":
                    values, errors, logs, _, seconds = worker.call_rows(job, node, op, body, feed)
                    logs_out(job, op, logs)
                    result(seq, errors, values, seconds)
                    if _restart_required(errors):
                        os._exit(1)
                elif mode == "expand":
                    rows, errors, logs = worker.call_expand(job, node, op, body, feed)
                    logs_out(job, op, logs)
                    result(seq, errors, rows)
                elif mode == "costs":
                    costs = worker.call_costs(job, node, op, body)
                    result(seq, [], pa.RecordBatch.from_pydict({"cost": pa.array(costs, pa.float64())}))
            except Exception:  # noqa: BLE001 - reported to the node, which retries or records it
                link.send(
                    json.dumps(
                        {"type": "Error", "seq": seq, "kind": "Worker", "message": traceback.format_exc()}
                    )
                )
            finally:
                link.running(None)

    threading.Thread(target=run_batches, daemon=True).start()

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
                    if site.op.name == m["op"] and site.op._is_class and site.shape != "actor":
                        worker._callable(site)
            elif kind == "Batch" and m["mode"] in ("rows", "expand", "costs"):
                batches.put((m, body))
            elif kind == "Batch":
                job, node, op = m["job"], m["node"], m["op"]
                code.use(job)
                if m["mode"] == "stream":
                    st = m["stream"]
                    if st["ranks"] > 1:
                        # torch.distributed reads the real environment.
                        os.environ.update(_rank_env(st["rank"], st["ranks"], st["call_id"], st["group"]))
                    feed = _LinkFeed(link, seq)
                    body = body.read_all().combine_chunks()
                    run = worker.start_stream(
                        job, node, op, st["call_id"], _part(body, "row"), _part(body, "values"),
                        _part(body, "resume"), [tuple(s) for s in st["starts"]], feed,
                        st["rank"], st["ranks"], st["group"], seed_value=st["seed"],
                    )  # fmt: skip
                else:
                    run = worker.start_source(job, node, op, m["stream"]["seed"])
                calls.start(seq, job, op, run)
                result(seq, [])
            elif kind == "Read":
                calls.read(m["call"], seq, m["max_rows"])
            elif kind == "Discard":
                # GPU handles this process exported that no reader will open.
                tensors.discard_handles(body.read_all().column(0))
        except Exception as e:  # noqa: BLE001 - reported to the node, which retries or records it
            if kind == "Assign":
                print(f"fieldgraph worker: cannot load job code: {e}", file=sys.stderr)
                continue
            link.send(
                json.dumps({"type": "Error", "seq": seq, "kind": "Worker", "message": traceback.format_exc()})
            )
