"""Python values <-> Arrow columns.

Dataclasses become structs (field metadata `fg.class` names the class), `Path`s become blob
hashes (`fg.blob`), dicts become structs over the union of their keys, lists become Arrow
lists, and anything else is pickled into a binary column (`fg.pickle`). Decoding rebuilds the
values from that metadata, so a worker receives the objects its function returned upstream.
"""

from __future__ import annotations

import dataclasses
import importlib
import pathlib
from collections.abc import Callable, Mapping
from typing import Any

import cloudpickle
import pyarrow as pa

CLASS = b"fg.class"
BLOB = b"fg.blob"
PICKLE = b"fg.pickle"

_INT64 = (-(2**63), 2**63 - 1)


class _Kind:
    __slots__ = ("tag", "fields", "cls", "elem")

    def __init__(
        self,
        tag: str,
        fields: dict[str, _Kind] | None = None,
        cls: str | None = None,
        elem: _Kind | None = None,
    ):
        self.tag = tag
        self.fields = fields
        self.cls = cls
        self.elem = elem


_NULL = _Kind("null")
_PICKLE = _Kind("pickle")


def class_name(t: type) -> str:
    return f"{t.__module__}:{t.__qualname__}"


def _kind(v: Any) -> _Kind:
    if v is None:
        return _NULL
    if isinstance(v, bool):
        return _Kind("bool")
    if isinstance(v, int):
        return _Kind("int") if _INT64[0] <= v <= _INT64[1] else _PICKLE
    if isinstance(v, float):
        return _Kind("float")
    if isinstance(v, str):
        return _Kind("str")
    if isinstance(v, bytes | bytearray | memoryview):
        return _Kind("bytes")
    if isinstance(v, pathlib.PurePath):
        return _Kind("path")
    if dataclasses.is_dataclass(v) and not isinstance(v, type):
        return _Kind(
            "struct",
            {f.name: _kind(getattr(v, f.name)) for f in dataclasses.fields(v)},
            cls=class_name(type(v)),
        )
    if isinstance(v, Mapping) and all(isinstance(k, str) for k in v):
        if not v:
            return _PICKLE
        return _Kind("struct", {k: _kind(x) for k, x in v.items()})
    if isinstance(v, list | tuple):
        elem = _NULL
        for x in v:
            elem = _merge(elem, _kind(x))
        return _Kind("list", elem=elem)
    item = getattr(v, "item", None)
    if callable(item) and getattr(v, "shape", None) == ():
        return _kind(item())
    return _PICKLE


def _merge(a: _Kind, b: _Kind) -> _Kind:
    if a.tag == "null":
        return b
    if b.tag == "null":
        return a
    if a.tag == b.tag:
        if a.tag == "struct":
            fields = dict(a.fields or {})
            for k, v in (b.fields or {}).items():
                fields[k] = _merge(fields[k], v) if k in fields else v
            return _Kind("struct", fields, cls=a.cls if a.cls == b.cls else None)
        if a.tag == "list":
            return _Kind("list", elem=_merge(a.elem or _NULL, b.elem or _NULL))
        return a
    if {a.tag, b.tag} <= {"int", "float"}:
        return _Kind("float")
    if {a.tag, b.tag} <= {"int", "bool"}:
        return _Kind("int")
    return _PICKLE


def _field(name: str, k: _Kind) -> pa.Field:
    meta: dict[bytes, bytes] = {}
    if k.tag == "null":
        t = pa.null()
    elif k.tag == "bool":
        t = pa.bool_()
    elif k.tag == "int":
        t = pa.int64()
    elif k.tag == "float":
        t = pa.float64()
    elif k.tag == "str":
        t = pa.string()
    elif k.tag == "bytes":
        t = pa.binary()
    elif k.tag == "path":
        t = pa.string()
        meta[BLOB] = b"1"
    elif k.tag == "struct":
        t = pa.struct([_field(n, v) for n, v in (k.fields or {}).items()])
        if k.cls:
            meta[CLASS] = k.cls.encode()
    elif k.tag == "list":
        t = pa.list_(_field("item", k.elem or _NULL))
    else:
        t = pa.binary()
        meta[PICKLE] = b"1"
    return pa.field(name, t, nullable=True, metadata=meta or None)


def _to_arrow_value(v: Any, k: _Kind, put_blob: Callable[[pathlib.Path], str]) -> Any:
    if v is None:
        return None
    tag = k.tag
    if tag == "pickle":
        return cloudpickle.dumps(v)
    if tag == "path":
        return put_blob(pathlib.Path(v))
    if tag == "float":
        return float(v)
    if tag in ("bool", "int", "str"):
        item = getattr(v, "item", None)
        return item() if callable(item) and not isinstance(v, int | str | bool) else v
    if tag == "bytes":
        return bytes(v)
    if tag == "struct":
        get = (lambda n: getattr(v, n, None)) if not isinstance(v, Mapping) else v.get
        return {n: _to_arrow_value(get(n), fk, put_blob) for n, fk in (k.fields or {}).items()}
    if tag == "list":
        return [_to_arrow_value(x, k.elem or _NULL, put_blob) for x in v]
    return v


def encode(
    name: str, values: list[Any], put_blob: Callable[[pathlib.Path], str]
) -> tuple[pa.Field, pa.Array]:
    """One column from Python values."""
    k = _NULL
    for v in values:
        k = _merge(k, _kind(v))
    f = _field(name, k)
    arr = pa.array([_to_arrow_value(v, k, put_blob) for v in values], type=f.type)
    return f, arr


def encode_records(
    records: list[Mapping[str, Any]],
    put_blob: Callable[[pathlib.Path], str],
    first: dict[str, pa.Array] | None = None,
) -> pa.RecordBatch:
    """A batch whose columns are the union of the records' keys (`first`: ready-made leading
    columns of the same length)."""
    names: list[str] = []
    seen: set[str] = set()
    for r in records:
        for n in r:
            if n not in seen:
                seen.add(n)
                names.append(n)
    fields: list[pa.Field] = []
    arrays: list[pa.Array] = []
    for n, a in (first or {}).items():
        fields.append(pa.field(n, a.type))
        arrays.append(a)
    for n in names:
        if first and n in first:
            continue
        f, a = encode(n, [r.get(n) for r in records], put_blob)
        fields.append(f)
        arrays.append(a)
    if not fields:
        return pa.RecordBatch.from_pydict({"__fg_empty": pa.nulls(len(records))})
    return pa.RecordBatch.from_arrays(arrays, schema=pa.schema(fields))


def as_record(v: Any) -> tuple[str, dict[str, Any]]:
    """`(type name, fields)` of a yielded value: dataclasses and dicts give their fields;
    anything else is one field named `value`."""
    if dataclasses.is_dataclass(v) and not isinstance(v, type):
        return class_name(type(v)), {f.name: getattr(v, f.name) for f in dataclasses.fields(v)}
    if isinstance(v, Mapping):
        return "dict", dict(v)
    return class_name(type(v)), {"value": v}


_classes: dict[str, Any] = {}


def _load_class(name: str) -> Any:
    if name not in _classes:
        module, _, qual = name.partition(":")
        obj: Any = None
        try:
            obj = importlib.import_module(module)
            for part in qual.split("."):
                obj = getattr(obj, part)
        except (ImportError, AttributeError):
            obj = None
        _classes[name] = obj
    return _classes[name]


def _rebuild(v: Any, f: pa.Field, blob_path: Callable[[str], str]) -> Any:
    if v is None:
        return None
    meta = f.metadata or {}
    if PICKLE in meta:
        return cloudpickle.loads(v)
    if BLOB in meta:
        return pathlib.Path(blob_path(v))
    t = f.type
    if pa.types.is_struct(t):
        d = {
            t.field(i).name: _rebuild(v.get(t.field(i).name), t.field(i), blob_path)
            for i in range(t.num_fields)
        }
        cls = _load_class(meta[CLASS].decode()) if CLASS in meta else None
        if cls is not None and dataclasses.is_dataclass(cls):
            names = {x.name for x in dataclasses.fields(cls) if x.init}
            obj = cls(**{k: x for k, x in d.items() if k in names})
            return obj
        return d
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        return [_rebuild(x, t.value_field, blob_path) for x in v]
    return v


def _needs_rebuild(f: pa.Field) -> bool:
    if f.metadata and (PICKLE in f.metadata or BLOB in f.metadata or CLASS in f.metadata):
        return True
    t = f.type
    if pa.types.is_struct(t):
        return True
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        return _needs_rebuild(t.value_field)
    return False


def decode(arr: pa.Array, f: pa.Field, blob_path: Callable[[str], str]) -> list[Any]:
    """Python values of one column."""
    values = arr.to_pylist()
    if not _needs_rebuild(f):
        return values
    return [_rebuild(v, f, blob_path) for v in values]


def decode_batch(batch: pa.RecordBatch, blob_path: Callable[[str], str]) -> dict[str, list[Any]]:
    return {f.name: decode(batch.column(i), f, blob_path) for i, f in enumerate(batch.schema)}
