"""Client handles: `Conn`, `Job`, `Result`, and shared validation/RPC helpers."""

import atexit
import functools
import json
import math
import os
import pathlib
from collections.abc import Callable, Iterable, Iterator, Mapping
from typing import TYPE_CHECKING, Any

import pyarrow as pa

from fieldgraph import blob, codec, walker
from fieldgraph.bind import Op

if TYPE_CHECKING:
    from fieldgraph.project import Project


class _Named:
    """A native object whose argument errors name their parameter in the message (errors.md)."""

    def __init__(self, native):
        self._native = native

    def __getattr__(self, attr: str):
        return functools.partial(_named_call, getattr(self._native, attr))


def _named_call(fn, *args, **kwargs):
    try:
        return fn(*args, **kwargs)
    except TypeError as e:
        if noted := [n.removeprefix("while processing ").strip("'") for n in getattr(e, "__notes__", ())]:
            raise TypeError(f"{', '.join(noted)}: {e}") from None
        raise
    finally:
        del fn  # a kept traceback must not keep the store open


@functools.cache
def _close_at_exit(native) -> None:
    atexit.register(native.close_all)


class Conn:
    """Project link to the native runtime and worker defs (never references `Project`)."""

    def __init__(self, name: str, store: str | None, cluster: str | None):
        self.name, self._store, self._cluster, self._workers, self._tables = name, store, cluster, {}, {}

    def close(self) -> None:
        self._tables.clear()
        self.__dict__.pop("_rt", None)

    @functools.cached_property
    def _rt(self):
        from fieldgraph import _native

        _close_at_exit(_native)
        native = _Named(_native)
        if self._cluster:
            ca = os.environ.get("FG_CA") or str(pathlib.Path.home() / ".fieldgraph" / "ca.pem")
            if not os.path.exists(ca):
                raise ValueError(f"cluster {self._cluster!r}: no CA at {ca} (FG_CA or ~/.fieldgraph/ca.pem)")
            return _Named(native.Client(self.name, self._cluster, self._store))
        return _Named(native.Runtime(self.name, self._store))

    def _edit(self, kind: str, table, *args) -> None:
        blobs = {}
        if kind == "append" and args[0]:
            self._rt.append(table.name, codec.encode_rows(args[0], blobs), paths(blobs))
        elif kind == "update":
            self._rt.update(table.name, args[0], codec.encode_rows([args[1]], blobs), paths(blobs))
        elif kind == "delete":
            self._rt.delete(table.name, args[0])

    def _blob(self, hash: str, at: bytes | None, name: str | None = None) -> blob.Blob:
        cache = os.environ.get("XDG_CACHE_HOME") or os.path.join(os.path.expanduser("~"), ".cache")
        fetch = lambda h, at, start, end: self._rt.blob_read(h, at, (start, end))
        return blob.Blob.at(os.path.join(cache, "fieldgraph"), hash, at, name, fetch)

    def _decode(self, batch: pa.RecordBatch) -> list[dict]:
        return codec.decode(batch, self._blob)

    def _lock(self, node) -> tuple[dict[str, str] | None, int]:
        """Worker lock versions (for project-dir `env`) and rank count for `node`."""
        groups, listed = {g.name.rpartition("#")[0] for g in node.groups}, []
        for name, w in self._workers.items():
            for e in w["ops"]:
                graph = getattr(e, "_fg_graph", False)
                op = e.__qualname__ if graph else e.name if isinstance(e, Op) else e
                if (op in groups) if graph else op == node.op.name:
                    listed.append((graph, name, w["env"], w["count"]))
        listed.sort()
        env, ranks = (listed[0][2] if listed else None), max((w[3] for w in listed), default=1)
        if env is None or env.startswith("docker://"):
            return None, ranks
        try:
            return walker.lock_versions(pathlib.Path(env) / "uv.lock"), ranks
        except (OSError, ValueError):
            return None, ranks


def paths(blobs: dict) -> dict[str, str]:
    return {h: str(p) for h, p in blobs.items()}


class Job:
    def __init__(self, project: "Project", job_id: str):
        self._project, self.id, self._final = project, job_id, None

    @property
    def status(self) -> str:
        return self._final or self._ended(self._project._rt.job_status(self.id))

    def _ended(self, state: str) -> str:
        if state not in ("queued", "running"):
            self._final = state
        return state

    def __repr__(self) -> str:
        return f"Job({self.id})"

    def wait(self, timeout: float | None = None) -> "Job":
        typed(timeout=(timeout, int | float | None))
        if self._final is None:
            self._ended(self._project._rt.wait(self.id, timeout))
        return self

    def cancel(self) -> None:
        self._project._rt.cancel(self.id)

    def progress(self) -> "Result":
        batches = list(self._project._rt.progress(self.id))
        return Result(lambda: iter(batches))

    def logs(self, *, op: Op | str | None = None, follow: bool = False) -> Iterator[str]:
        return self._project._rt.logs(self.id, op.name if isinstance(op, Op) else op, follow)

    def pin(self) -> None:
        self._project._rt.pin(self.id)


def typed(**args: tuple) -> None:
    for k, (v, t) in args.items():
        if not isinstance(v, t):
            raise TypeError(f"{k} is {getattr(t, '__name__', t)}, not {type(v).__name__}")


def sql_params(params: Any) -> Any:
    """Validates SQL params (no NaN/inf or >64-bit ints) and normalizes them through JSON."""
    if isinstance(params, Mapping):
        named = [(f":{k}", v) for k, v in params.items()]
    elif isinstance(params, str) or not isinstance(params, Iterable | None):
        raise TypeError(f"params is a sequence or a mapping, not {type(params).__name__}")
    else:
        named = [(f"${i}", v) for i, v in enumerate(params or (), 1)]
    for label, top in named:
        stack = [top]
        while stack:
            v = stack.pop()
            if isinstance(v, int) and not isinstance(v, bool) and not -(2**63) <= v < 2**64:
                raise ValueError(f"SQL parameter {label} of params = {v} does not fit 64 bits")
            if isinstance(v, float) and not math.isfinite(v):
                raise ValueError(f"SQL parameter {label} of params = {v} has no SQL literal")
            stack.extend(v.values() if isinstance(v, dict) else v if isinstance(v, (list, tuple)) else ())
    return json.loads(json.dumps(params, default=str))


class Result:
    def __init__(self, open_reader: Callable[[], Iterable[pa.RecordBatch]], query: str = ""):
        self._open, self._query = open_reader, query

    def __iter__(self) -> Iterator[pa.RecordBatch]:
        return iter(self._open())

    def to_arrow(self) -> pa.Table:
        return pa.Table.from_batches(list(self))

    def to_pandas(self):
        return self.to_arrow().to_pandas()

    def to_pylist(self) -> list[dict]:
        return self.to_arrow().to_pylist()


def worker_defs(workers: dict, graph: bytes | None = None) -> list[dict]:
    by_graph: dict[str, list[str]] = {}
    if graph is not None:
        g = json.loads(graph)
        ops = {}
        for name, body in g.get("nodes", ()):
            for kind in ("Column", "Rows", "Value", "Actor"):
                if kind in body:
                    ops[json.dumps(name, sort_keys=True)] = body[kind]["op"]["name"]
                    break
        for gname, members in g.get("groups", ()):
            seen = by_graph.setdefault(gname.rpartition("#")[0], [])
            for m in members:
                if (op := ops.get(json.dumps(m, sort_keys=True))) is not None and op not in seen:
                    seen.append(op)

    explicit = set()
    for w in workers.values():
        for o in w["ops"]:
            if not getattr(o, "_fg_graph", False):
                explicit.add(o.name if isinstance(o, Op) else o)

    def entries(w_ops) -> list[dict]:
        out = []
        for o in w_ops:
            if getattr(o, "_fg_graph", False):
                qual = o.__qualname__
                if members := by_graph.get(qual):
                    out.extend({"op": op, "graph": qual} for op in members if op not in explicit)
                elif graph is None:
                    out.append({"op": qual, "graph": qual})
            else:
                out.append({"op": o.name if isinstance(o, Op) else o, "graph": None})
        return out

    return [{"name": n, **w, "ops": entries(w["ops"])} for n, w in workers.items()]
