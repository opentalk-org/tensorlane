"""Thin Client SDK: `Project`, `Job`, `Result`, and interactive `.tlane`/`.trun` helpers."""

import atexit
import contextlib
import functools
import itertools
import json
import math
import os
import pathlib
import re
import weakref
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from typing import Any

import pyarrow as pa

from fieldgraph import blob, codec
from fieldgraph.actors import Actor

_IDLE = re.compile(r"(\d+)([smh])")
_HEX64 = re.compile(r"[0-9a-f]{64}")


class VersionGone(Exception):
    """The run or version a query names was removed by retention and `fg gc`."""


class PermissionDenied(Exception):
    """The token does not give access to that organization, project, job, source or blob."""


def _typed(**args: tuple) -> None:
    for k, (v, t) in args.items():
        if not isinstance(v, t):
            raise TypeError(f"{k} is {getattr(t, '__name__', t)}, not {type(v).__name__}")


def _name(name: str, what: str = "name") -> str:
    _typed(**{what: (name, str)})
    bad = (
        (not name or name.startswith(("_", "fg.")) or any(not p for p in name.split(".")))
        if what.endswith("table name")
        else (not name or "." in name or name.startswith("_"))
    )
    if bad:
        raise ValueError(f"{what} {name!r}: invalid identifier")
    return name


def _ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _sql_params(params: Any) -> Any:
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
                raise ValueError(f"SQL parameter {label} = {v} does not fit 64 bits")
            if isinstance(v, float) and not math.isfinite(v):
                raise ValueError(f"SQL parameter {label} = {v} has no SQL literal")
            stack.extend(v.values() if isinstance(v, dict) else v if isinstance(v, (list, tuple)) else ())
    return json.loads(json.dumps(params, default=str))


def _materialize(v: Any) -> Any:
    if isinstance(v, blob.Blob):
        return pathlib.Path(os.fspath(v))
    if isinstance(v, list):
        return [_materialize(x) for x in v]
    return {k: _materialize(x) for k, x in v.items()} if isinstance(v, dict) else v


@functools.cache
def _close_at_exit(native) -> None:
    atexit.register(native.close_all)


class _Conn:
    """Link to the native runtime (never references `Project`, so GC closes cleanly)."""

    def __init__(self, name: str, store: str | None, cluster: str | None):
        self.name, self._store, self._cluster = name, store, cluster

    def close(self) -> None:
        self.__dict__.pop("_rt", None)

    @functools.cached_property
    def _rt(self):
        from fieldgraph import _native

        _close_at_exit(_native)
        if self._cluster:
            ca = os.environ.get("FG_CA") or str(pathlib.Path.home() / ".fieldgraph" / "ca.pem")
            if not os.path.exists(ca):
                raise ValueError(f"cluster {self._cluster!r}: no CA at {ca} (FG_CA or ~/.fieldgraph/ca.pem)")
            return _native.Client(self.name, self._cluster, self._store)
        return _native.Runtime(self.name, self._store)

    def _blob(self, hash: str, at: bytes | None, name: str | None = None) -> blob.Blob:
        cache = os.environ.get("XDG_CACHE_HOME") or os.path.join(os.path.expanduser("~"), ".cache")
        fetch = lambda h, at, start, end: self._rt.blob_read(h, at, (start, end))
        return blob.Blob.at(os.path.join(cache, "fieldgraph"), hash, at, name, fetch)

    def _decode(self, batch: pa.RecordBatch) -> list[dict]:
        return codec.decode(batch, self._blob)


class Result:
    """Streaming SQL query result."""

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


class Job:
    """Handle to a submitted job."""

    def __init__(self, conn: _Conn, job_id: str):
        self._conn, self.id, self._final = conn, job_id, None

    @property
    def status(self) -> str:
        return self._final or self._ended(self._conn._rt.job_status(self.id))

    def _ended(self, state: str) -> str:
        if state not in ("queued", "running"):
            self._final = state
        return state

    def __repr__(self) -> str:
        return f"Job({self.id})"

    def wait(self, timeout: float | None = None) -> "Job":
        _typed(timeout=(timeout, int | float | None))
        if self._final is None:
            self._ended(self._conn._rt.wait(self.id, timeout))
        return self

    def cancel(self) -> None:
        self._conn._rt.cancel(self.id)

    def progress(self) -> Result:
        batches = list(self._conn._rt.progress(self.id))
        return Result(lambda: iter(batches))

    def logs(self, *, op: str | None = None, follow: bool = False) -> Iterator[str]:
        return self._conn._rt.logs(self.id, op, follow)

    def pin(self) -> None:
        self._conn._rt.pin(self.id)

    def tag(self, name: str) -> None:
        _typed(name=(name, str))
        self._conn._rt.tag(self.id, name)


def project(name: str, *, store: str | None = None, cluster: str | None = None) -> "Project":
    """Open or create a Fieldgraph project."""
    _typed(name=(name, str), store=(store, str | None), cluster=(cluster, str | None))
    if name in ("", ".", "..") or any(c in name for c in "/\\\0"):
        raise ValueError(f"project name {name!r}: a file name, not '.' or '..', without '/', '\\' or NUL")
    p = Project(name, store, cluster=cluster)
    _ = p._conn._rt
    return p


class Project:
    """Thin client handle to a Fieldgraph project."""

    def __init__(self, name: str, store: str | None = None, *, cluster: str | None = None):
        self._conn = _Conn(name, store, cluster)
        weakref.finalize(self, self._conn.close)
        self.name, self._store, self._cluster = name, store, cluster

    def __repr__(self) -> str:
        return f"Project({self.name})"

    def _resolve_lane(self, lane: str, var_file: str | None) -> tuple[bytes, dict]:
        _typed(lane=(lane, str), var_file=(var_file, str | None))
        vfs = [var_file] if var_file is not None else []
        return self._conn._rt.resolve_lane(lane, vfs)

    def _resolve_mutable(
        self, lane: str, target: str, var_file: str | None, items: list | None = None
    ) -> str:
        _name(target, "table name")
        info = self._resolve_lane(lane, var_file)[1].get("tables", {}).get(target)
        if info is None:
            raise ValueError(f"target {target!r} is not declared in {lane!r}")
        if not info.get("is_root") or info.get("read_only"):
            raise ValueError(f"cannot mutate derived or read-only target {target!r}")
        if (fields := set(info.get("fields") or ())) and items:
            allowed = fields | {"id", "_id"}
            for row in items:
                if isinstance(row, Mapping) and (
                    bad := [k for k in row if not k.startswith("_") and k not in allowed]
                ):
                    raise ValueError(f"{target}: unknown column(s) {bad} not in {sorted(fields)}")
        return info["source_id"]

    def sql(
        self,
        lane: str | None,
        query: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        var_file: str | None = None,
    ) -> Result:
        _typed(lane=(lane, str | None), query=(query, str))
        if lane is None and "fg." not in query.lower():
            raise ValueError("p.sql requires a .tlane/.trun path for non-system tables")
        ir = None if lane is None else self._resolve_lane(lane, var_file)[0]
        return Result(lambda: self._conn._rt.sql(query, _sql_params(params), ir), query)

    def get(self, lane: str | None, ref: str, *, var_file: str | None = None) -> Any:
        _typed(lane=(lane, str | None), ref=(ref, str))
        if _HEX64.fullmatch(ref):
            return self._conn._blob(ref, self._conn._rt.get_blob(ref)[0])
        if lane is None:
            raise ValueError("p.get requires a .tlane/.trun path for non-blob refs")
        ir, meta = self._resolve_lane(lane, var_file)
        if "." in ref:
            tbl, col = ref.rsplit(".", 1)
            info = meta.get("tables", {}).get(tbl)
            resolved_tbl = info["qualified"] if info is not None else tbl
            try:
                got = self._conn._rt.get_column(resolved_tbl, col, ir)
                if got.num_columns and codec._plain(got.schema.field(0)):
                    return got.column(0).to_pylist()
                rows = (self._conn._decode(b.select([0]).rename_columns(["value"])) for b in got.to_batches())
                return [r["value"] for r in itertools.chain.from_iterable(rows)]
            except (KeyError, ValueError):
                pass
        return self._conn._decode(self._conn._rt.get_value(ref, []))[0]["value"]

    def append(
        self, lane: str, target: str, rows: Iterable[Mapping | Any], *, var_file: str | None = None
    ) -> None:
        self._write_rows(lane, target, rows, var_file, "append")

    def upsert(
        self, lane: str, target: str, rows: Iterable[Mapping | Any], *, var_file: str | None = None
    ) -> None:
        self._write_rows(lane, target, rows, var_file, "upsert")

    def replace(
        self, lane: str, target: str, rows: Iterable[Mapping | Any], *, var_file: str | None = None
    ) -> None:
        self._write_rows(lane, target, rows, var_file, "replace")

    def _write_rows(
        self, lane: str, target: str, rows: Iterable[Mapping | Any], var_file: str | None, mode: str
    ) -> None:
        items = list(rows)
        source_id = self._resolve_mutable(lane, target, var_file, items)
        if not items and mode != "replace":
            return
        blobs: dict = {}
        batch = codec.encode_rows(items, blobs)
        paths = {h: str(p) for h, p in blobs.items()}
        if mode == "upsert":
            self._conn._rt.upsert(source_id, batch, paths)
        else:
            self._conn._rt.append(source_id, batch, paths, mode == "replace")

    def delete(
        self,
        lane: str,
        target: str,
        *,
        ids: Sequence[str] | None = None,
        where: str | None = None,
        var_file: str | None = None,
    ) -> None:
        source_id = self._resolve_mutable(lane, target, var_file)
        if (ids is None) == (where is None):
            raise ValueError("delete takes exactly one of ids=... or where=...")
        if ids is not None:
            if id_list := [str(i) for i in ids]:
                self._conn._rt.delete(source_id, id_list)
        else:
            _typed(where=(where, str))
            self._conn._rt.delete_where(source_id, where)

    def actor(self, name: str, *, idle: str | None = "10m") -> Actor:
        _name(name, "actor name")
        _typed(idle=(idle, str | None))
        m = None if idle is None else _IDLE.fullmatch(idle)
        if idle is not None and m is None:
            raise ValueError(f"idle {idle!r}: nonnegative seconds, minutes or hours, as '90s', '10m', '2h'")
        secs = m and int(m[1]) * {"s": 1, "m": 60, "h": 3600}[m[2]]
        return Actor(self._conn, name, secs)

    def job(self, id: str) -> Job:
        self._conn._rt.job_status(id)
        return Job(self._conn, id)

    def check_lane(self, path_or_src: str, *, strict: bool = False) -> dict:
        _typed(path_or_src=(path_or_src, str), strict=(strict, bool))
        return self._conn._rt.check_lane(path_or_src, strict)

    def plan_lane(self, path_or_src: str, *, target: str | None = None) -> dict:
        _typed(path_or_src=(path_or_src, str), target=(target, str | None))
        return self._conn._rt.plan_lane(path_or_src, target)

    def run_lane(
        self,
        path_or_src: str,
        *,
        target: str | None = None,
        limit: int | None = None,
        follow: bool = False,
        keep: Sequence[str] = (),
        refresh: Sequence[str] = (),
        tag: str | None = None,
        scratch: bool = False,
        replace: Sequence[str] = (),
        var_files: Sequence[str] | None = None,
    ) -> Job:
        _typed(path_or_src=(path_or_src, str), target=(target, str | None), follow=(follow, bool))
        _typed(tag=(tag, str | None), scratch=(scratch, bool))
        vfs = list(var_files) if var_files else []
        jid = self._conn._rt.run_lane(
            path_or_src, target, limit, follow, list(keep), list(refresh), tag, scratch, list(replace), vfs
        )
        return Job(self._conn, jid)

    def preview(
        self,
        lane: str,
        target: str,
        *,
        limit: int = 3,
        ids: Sequence[str] | None = None,
        var_file: str | None = None,
    ) -> list[dict]:
        _typed(target=(target, str), limit=(limit, int))
        tbl, _, col = target.partition(".")
        q = f"SELECT {'id, ' + _ident(col) if col else '*'} FROM {_ident(tbl)}"
        if ids is not None:
            q += " WHERE id IN (" + ", ".join("'" + str(i).replace("'", "''") + "'" for i in ids) + ")"
        return [
            r for b in self.sql(lane, f"{q} LIMIT {limit}", var_file=var_file) for r in self._conn._decode(b)
        ]

    def inputs(self, lane: str, target: str, *, id: str, var_file: str | None = None) -> dict:
        _typed(target=(target, str), id=(id, str))
        tbl, _, col = target.partition(".")
        rows = [
            r
            for b in self.sql(
                lane, f"SELECT * FROM {_ident(tbl)} WHERE _id = $1 LIMIT 1", [id], var_file=var_file
            )
            for r in self._conn._decode(b)
        ]
        if not rows:
            raise KeyError(f"{tbl}: row id {id!r} not found")
        row = {k: _materialize(v) for k, v in rows[0].items() if not k.startswith("__fg_")}
        if col:
            row.pop(col, None)
        return row

    def trace(self, lane: str, target: str, *, id: str, var_file: str | None = None) -> dict:
        _typed(target=(target, str), id=(id, str))
        rows = [
            r
            for b in self.sql(
                lane, f"SELECT * FROM {_ident(target)} WHERE _id = $1 LIMIT 1", [id], var_file=var_file
            )
            for r in self._conn._decode(b)
        ]
        errors: list[dict] = []
        with contextlib.suppress(Exception):
            errors = self.sql(None, "SELECT * FROM fg.errors WHERE _id = $1", [id]).to_pylist()
        return {"table": target, "id": id, "row": rows[0] if rows else None, "errors": errors}

    def gc(self, target: str | None = None) -> dict:
        return self._conn._rt.gc(target)
