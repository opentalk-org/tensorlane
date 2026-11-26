"""Python values <-> Arrow columns.

Native forms (decoding gives back the same type):
- `None`, `bool`, `int` (int64), `float`, `str`, `bytes`: their Arrow types.
- `datetime` a timestamp (aware ones in UTC), `date` a date, `timedelta` a duration (us),
  a naive `time` a time64 (us).
- `uuid.UUID` and `decimal.Decimal`: their text (`fg.uuid`, `fg.decimal`), so SQL compares
  and casts them; an `Enum` member: its name (`fg.enum` names the class).
- Dataclasses: structs (`fg.class` names the class). Dicts with str keys: structs over the
  union of their keys. Other dicts (int, UUID, enum, ... keys; the empty dict) and dataclass
  fields annotated `dict[K, V]`: maps, stored as `list<struct<key, value>>` (`fg.map`).
- Lists: Arrow lists; tuples, sets and frozensets too, marked `fg.seq` (a set's elements in
  sorted order).
- `Path`s: blob hashes (`fg.blob`; a directory is one blob, a tar archive whose first member
  is `.fieldgraph-directory`, unpacked next to the blob when read).
- NumPy arrays and scalars, torch tensors and pyarrow arrays (`tensors.py`).

Anything else is pickled into a binary column (`fg.pickle`): other objects, an aware `time`,
and a column whose values do not merge into one type (an int and a str, a list and a tuple,
members of two enums). Fields take their type from the dataclass annotations when those fix
one (`declared_schema`, also the columns of a table with no rows yet): a union is the merge
of its members, as rows of mixed members are; `npt.NDArray[X]` is a tensor of X. Decoding
rebuilds the values from that metadata, so a worker receives the objects its function
returned upstream.
"""

from __future__ import annotations

import dataclasses
import datetime
import decimal
import enum
import importlib
import os
import pathlib
import shutil
import sys
import tarfile
import tempfile
import types
import typing
import uuid
from collections.abc import Callable, Mapping
from typing import Any

import cloudpickle
import pyarrow as pa

from fieldgraph.cache import keys
from fieldgraph.tables import tensors

CLASS = b"fg.class"
BLOB = b"fg.blob"
PICKLE = b"fg.pickle"
MAP = b"fg.map"
ENUM = b"fg.enum"
UUID = b"fg.uuid"
DECIMAL = b"fg.decimal"
SEQ = b"fg.seq"

_INT64 = (-(2**63), 2**63 - 1)


class _Kind:
    __slots__ = ("tag", "fields", "cls", "elem", "key")

    def __init__(
        self,
        tag: str,
        fields: dict[str, _Kind] | None = None,
        cls: str | None = None,
        elem: _Kind | None = None,
        key: _Kind | None = None,
    ):
        self.tag = tag
        self.fields = fields
        self.cls = cls
        self.elem = elem
        # The key kind of a map (`None`: str).
        self.key = key


_NULL = _Kind("null")
_PICKLE = _Kind("pickle")
_STR = _Kind("str")
_SEQUENCES = ("list", "tuple", "set", "frozenset")
# Kinds a map key can have.
_KEYS = (
    "null",
    "bool",
    "int",
    "float",
    "str",
    "bytes",
    "datetime",
    "utc",
    "date",
    "duration",
    "time",
    "uuid",
    "enum",
)


_EXACT_FLOAT = 2**53


class _Unfit(ValueError):
    """A value its column's Arrow type cannot hold exactly."""


def _find_unfit(v: Any) -> str | None:
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, int):
        if not _INT64[0] <= v <= _INT64[1]:
            return _beyond_int64(v)
        return None
    if dataclasses.is_dataclass(v) and not isinstance(v, type):
        for f in dataclasses.fields(v):
            why = _find_unfit(getattr(v, f.name))
            if why is not None:
                return why
        return None
    if isinstance(v, Mapping):
        for k, x in v.items():
            why = _find_unfit(k) or _find_unfit(x)
            if why is not None:
                return why
        return None
    if isinstance(v, list | tuple | set | frozenset):
        elems = list(v)
        floats = any(type(x) is float for x in elems)
        for x in elems:
            if isinstance(x, int) and not isinstance(x, bool):
                if not _INT64[0] <= x <= _INT64[1]:
                    return _beyond_int64(x)
                if floats and not -_EXACT_FLOAT <= x <= _EXACT_FLOAT:
                    return _beyond_float(x)
            else:
                why = _find_unfit(x)
                if why is not None:
                    return why
        return None
    return None


def unfit(values: list[Any]) -> dict[int, str]:
    """The values (by index) one column cannot hold exactly: an int outside int64, or an int
    beyond 2**53 next to floats (recursively across nested dicts, dataclasses and sequences)."""
    floats = any(type(v) is float for v in values)
    out: dict[int, str] = {}
    for i, v in enumerate(values):
        if isinstance(v, int) and not isinstance(v, bool):
            if not _INT64[0] <= v <= _INT64[1]:
                out[i] = _beyond_int64(v)
            elif floats and not -_EXACT_FLOAT <= v <= _EXACT_FLOAT:
                out[i] = _beyond_float(v)
        elif v is not None:
            why = _find_unfit(v)
            if why is not None:
                out[i] = why
    if not out:
        struct_rows: list[tuple[int, dict[str, Any]]] = []
        for i, v in enumerate(values):
            if dataclasses.is_dataclass(v) and not isinstance(v, type):
                struct_rows.append((i, {f.name: getattr(v, f.name) for f in dataclasses.fields(v)}))
            elif isinstance(v, Mapping) and v and all(isinstance(k, str) for k in v):
                struct_rows.append((i, dict(v)))
        if struct_rows:
            all_keys = {k for _, d in struct_rows for k in d}
            for k in all_keys:
                sub = unfit([d.get(k) for _, d in struct_rows])
                for j, why in sub.items():
                    out.setdefault(struct_rows[j][0], why)
    return out


def _beyond_int64(v: int) -> str:
    return f"{v} does not fit an int64 column; store it as a str"


def _beyond_float(v: int) -> str:
    return (
        f"{v} is an int beyond 2**53 in a column that also holds floats, so float64 would not "
        "hold it exactly; give the column one type"
    )


def class_name(t: type) -> str:
    return f"{t.__module__}:{t.__qualname__}"


def _kind(v: Any) -> _Kind:
    if v is None:
        return _NULL
    if isinstance(v, enum.Enum):
        return _Kind("enum", cls=class_name(type(v)))
    if isinstance(v, bool):
        return _Kind("bool")
    if isinstance(v, int):
        if not _INT64[0] <= v <= _INT64[1]:
            raise _Unfit(_beyond_int64(v))
        return _Kind("int")
    if isinstance(v, float):
        return _Kind("float")
    if isinstance(v, str):
        return _Kind("str")
    if isinstance(v, bytes | bytearray | memoryview):
        return _Kind("bytes")
    if isinstance(v, datetime.datetime):
        return _Kind("datetime" if v.tzinfo is None else "utc")
    if isinstance(v, datetime.date):
        return _Kind("date")
    if isinstance(v, datetime.timedelta):
        return _Kind("duration")
    if isinstance(v, datetime.time):
        return _Kind("time") if v.tzinfo is None else _PICKLE
    if isinstance(v, uuid.UUID):
        return _Kind("uuid")
    if isinstance(v, decimal.Decimal):
        return _Kind("decimal")
    if isinstance(v, pathlib.PurePath):
        return _Kind("path")
    if dataclasses.is_dataclass(v) and not isinstance(v, type):
        hints = _class_hints(type(v))
        return _Kind(
            "struct",
            {f.name: _hinted(getattr(v, f.name), hints.get(f.name, _NULL)) for f in dataclasses.fields(v)},
            cls=class_name(type(v)),
        )
    if isinstance(v, Mapping):
        if v and all(isinstance(k, str) for k in v):
            return _Kind("struct", {k: _kind(x) for k, x in v.items()})
        return _map_kind(v, _NULL, _NULL)
    if isinstance(v, list | tuple | set | frozenset):
        elem = _NULL
        for x in v:
            elem = _merge(elem, _kind(x))
        tag = "list" if isinstance(v, list) else "tuple" if isinstance(v, tuple) else type(v).__name__
        return _Kind(tag if tag in _SEQUENCES else "list", elem=elem)
    described = tensors.describe(v)
    if described is not None:
        return _Kind(described[0], cls=described[1])
    item = getattr(v, "item", None)
    if callable(item) and getattr(v, "shape", None) == ():
        return _kind(item())
    return _PICKLE


def _map_kind(v: Mapping, key: _Kind, elem: _Kind) -> _Kind:
    """A dict as a map: its keys of one kind a map key can have, its values merged."""
    for k, x in v.items():
        key = _merge(key, _kind(k))
        elem = _merge(elem, _kind(x))
    if key.tag not in _KEYS:
        return _PICKLE
    return _Kind("map", elem=elem, key=key)


_ARRAYS = ("tensor", "array", "chunked", "npscalar")


def _primitive(k: _Kind) -> _Kind:
    """A NumPy scalar kind as the Python number kind it merges with."""
    if k.tag != "npscalar":
        return k
    return _Kind("float" if (k.cls or "").startswith("float") else "int")


_SIMPLE = {
    bool: "bool",
    int: "int",
    float: "float",
    str: "str",
    bytes: "bytes",
    datetime.datetime: "datetime",
    datetime.date: "date",
    datetime.timedelta: "duration",
    datetime.time: "time",
    uuid.UUID: "uuid",
    decimal.Decimal: "decimal",
}
_hints: dict[type, dict[str, _Kind]] = {}


def _hint(tp: Any, depth: int = 0) -> _Kind:
    """The kind an annotation promises, so a field that is None in every row still has its
    column type (a dataclass declares its columns). Unknown annotations give no hint."""
    if depth > 8:
        return _NULL
    if tp in _SIMPLE:
        return _Kind(_SIMPLE[tp])
    if isinstance(tp, type) and issubclass(tp, pathlib.PurePath):
        return _Kind("path")
    if isinstance(tp, type) and issubclass(tp, enum.Enum):
        return _Kind("enum", cls=class_name(tp))
    if isinstance(tp, type) and dataclasses.is_dataclass(tp):
        return _Kind(
            "struct",
            {n: k for n, k in _class_hints(tp, depth + 1).items()},
            cls=class_name(tp),
        )
    dtype = tensors.annotated_dtype(tp)
    if dtype is not None:
        return _Kind("tensor", cls=dtype)
    origin, args = typing.get_origin(tp), typing.get_args(tp)
    if origin in (typing.Union, types.UnionType):
        # Values of every member merge into one column, as rows of mixed members do.
        merged = _NULL
        for a in args:
            if a is type(None):
                continue
            k = _hint(a, depth + 1)
            if k.tag == "null":
                return _NULL
            merged = _merge(merged, k)
        # Members that only pickle together leave the type to the rows.
        return _NULL if merged.tag == "pickle" else merged
    if origin in (list, tuple, set, frozenset) and args:
        elem = _NULL
        for a in args:
            if a is Ellipsis:
                continue
            k = _hint(a, depth + 1)
            if k.tag == "null":
                elem = _NULL
                break
            elem = _merge(elem, k)
        return _Kind(origin.__name__, elem=elem)
    if origin is dict and len(args) == 2:
        key = _hint(args[0], depth + 1)
        if key.tag not in _KEYS:
            return _NULL
        return _Kind("map", elem=_hint(args[1], depth + 1), key=key)
    return _NULL


def _hinted(v: Any, hint: _Kind) -> _Kind:
    """The kind of a field value, given its annotation: a `dict[str, X]` field is a map."""
    if v is None:
        return hint
    if hint.tag == "map" and isinstance(v, Mapping):
        return _map_kind(v, hint.key or _STR, hint.elem or _NULL)
    return _kind(v)


def _class_hints(cls: type, depth: int = 0) -> dict[str, _Kind]:
    if cls not in _hints:
        try:
            annotations = typing.get_type_hints(cls)
        except Exception:  # noqa: BLE001 - unresolvable forward references give no hints
            annotations = {}
        _hints[cls] = {f.name: _hint(annotations.get(f.name), depth) for f in dataclasses.fields(cls)}
    return _hints[cls]


def declared_schema(cls: Any) -> str | None:
    """The columns a yielded dataclass type declares, as a hex Arrow IPC schema (the node
    runtime gives an empty output table these columns); `None` for other types."""
    if not (isinstance(cls, type) and dataclasses.is_dataclass(cls)):
        return None
    fields = [_field(n, k) for n, k in _class_hints(cls).items() if k.tag != "null"]
    return pa.schema(fields).serialize().to_pybytes().hex()


def record_hints(type_name: str) -> dict[str, _Kind]:
    """Column kinds of the records of one yielded type (`as_record`), from its annotations."""
    try:
        cls = _load_class(type_name)
    except Exception:  # noqa: BLE001 - dict yields and unknown types give no hints
        return {}
    return _class_hints(cls) if isinstance(cls, type) and dataclasses.is_dataclass(cls) else {}


def _merge(a: _Kind, b: _Kind) -> _Kind:
    if a.tag == "null":
        return b
    if b.tag == "null":
        return a
    if a.tag in _ARRAYS or b.tag in _ARRAYS:
        if a.tag == b.tag and a.cls == b.cls:
            return a
        if "npscalar" in (a.tag, b.tag):
            return _merge(_primitive(a), _primitive(b))
        return _PICKLE
    if a.tag == b.tag:
        if a.tag == "struct":
            fields = dict(a.fields or {})
            for k, v in (b.fields or {}).items():
                fields[k] = _merge(fields[k], v) if k in fields else v
            return _Kind("struct", fields, cls=a.cls if a.cls == b.cls else None)
        if a.tag in _SEQUENCES:
            return _Kind(a.tag, elem=_merge(a.elem or _NULL, b.elem or _NULL))
        if a.tag == "map":
            key = _merge(a.key or _STR, b.key or _STR)
            if key.tag not in _KEYS:
                return _PICKLE
            return _Kind("map", elem=_merge(a.elem or _NULL, b.elem or _NULL), key=key)
        if a.tag == "enum" and a.cls != b.cls:
            return _PICKLE
        return a
    if {a.tag, b.tag} <= {"int", "float"}:
        return _Kind("float")
    if {a.tag, b.tag} <= {"int", "bool"}:
        return _Kind("int")
    return _PICKLE


def _field(name: str, k: _Kind) -> pa.Field:
    meta: dict[bytes, bytes] = {}
    if k.tag in _ARRAYS:
        t, meta = tensors.arrow_type(k.tag, k.cls or "")
    elif k.tag == "null":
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
    elif k.tag == "datetime":
        t = pa.timestamp("us")
    elif k.tag == "utc":
        t = pa.timestamp("us", tz="UTC")
    elif k.tag == "date":
        t = pa.date32()
    elif k.tag == "duration":
        t = pa.duration("us")
    elif k.tag == "time":
        t = pa.time64("us")
    elif k.tag == "uuid":
        t = pa.string()
        meta[UUID] = b"1"
    elif k.tag == "decimal":
        t = pa.string()
        meta[DECIMAL] = b"1"
    elif k.tag == "enum":
        t = pa.string()
        meta[ENUM] = (k.cls or "").encode()
    elif k.tag == "path":
        t = pa.string()
        meta[BLOB] = b"1"
    elif k.tag == "struct":
        t = pa.struct([_field(n, v) for n, v in (k.fields or {}).items()])
        if k.cls:
            meta[CLASS] = k.cls.encode()
    elif k.tag in _SEQUENCES:
        t = pa.list_(_field("item", k.elem or _NULL))
        if k.tag != "list":
            meta[SEQ] = k.tag.encode()
    elif k.tag == "map":
        # Stored as list<struct<key, value>> (every reader handles that layout).
        value = _field("value", k.elem if k.elem and k.elem.tag != "null" else _STR)
        key = _field("key", k.key if k.key and k.key.tag != "null" else _STR).with_nullable(False)
        t = pa.list_(pa.field("item", pa.struct([key, value])))
        meta[MAP] = b"1"
    else:
        t = pa.binary()
        meta[PICKLE] = b"1"
    return pa.field(name, t, nullable=True, metadata=meta or None)


def _to_arrow_value(v: Any, k: _Kind, blobs: Mapping[pathlib.Path, str]) -> Any:
    """`blobs`: the hash of each `Path` value, from the batch's one `put_blobs` call."""
    if v is None:
        return None
    tag = k.tag
    if tag in _ARRAYS:
        return tensors.to_value(v, tag)
    if tag == "pickle":
        return cloudpickle.dumps(v)
    if tag == "path":
        p = pathlib.Path(v)
        if p not in blobs:
            raise FileNotFoundError(f"file {p} does not exist")
        return blobs[p]
    if tag == "float":
        if isinstance(v, int) and not -_EXACT_FLOAT <= v <= _EXACT_FLOAT:
            raise _Unfit(_beyond_float(v))
        return float(v)
    if tag in ("bool", "int", "str"):
        item = getattr(v, "item", None)
        return item() if callable(item) and not isinstance(v, int | str | bool) else v
    if tag == "bytes":
        return bytes(v)
    if tag == "utc":
        return v.astimezone(datetime.UTC)
    if tag in ("uuid", "decimal"):
        return str(v)
    if tag == "enum":
        return v.name
    if tag == "struct":
        get = (lambda n: getattr(v, n, None)) if not isinstance(v, Mapping) else v.get
        return {n: _to_arrow_value(get(n), fk, blobs) for n, fk in (k.fields or {}).items()}
    if tag in _SEQUENCES:
        if tag in ("set", "frozenset"):
            v = _ordered(v)
        return [_to_arrow_value(x, k.elem or _NULL, blobs) for x in v]
    if tag == "map":
        key, elem = k.key or _STR, k.elem or _STR
        return [
            {"key": _to_arrow_value(n, key, blobs), "value": _to_arrow_value(x, elem, blobs)}
            for n, x in v.items()
        ]
    return v


def _ordered(v: set | frozenset) -> list:
    """A set's elements in a fixed order (sorted when they compare), so equal sets store
    equal cells."""
    try:
        return sorted(v)
    except TypeError:
        return sorted(v, key=repr)


def encode(
    name: str,
    values: list[Any],
    put_blobs: Callable[[list[pathlib.Path], list[str | None]], list[str]],
    hint: _Kind = _NULL,
) -> tuple[pa.Field, pa.Array]:
    """One column from Python values (`hint`: the kind annotations promise). Its files go in
    one `put_blobs` call."""
    try:
        fast = _encode_uniform(name, values, hint)
        if fast is not None:
            return fast
        with tempfile.TemporaryDirectory() as tmp:
            blobs = _gather([values], pathlib.Path(tmp), put_blobs)
            return _encode_general(name, values, blobs, hint)
    except _Unfit as e:
        raise _Unfit(f"column {name!r}: {e}") from None


def _gather(
    columns: list[list[Any]],
    tmp: pathlib.Path,
    put_blobs: Callable[[list[pathlib.Path], list[str | None]], list[str]],
) -> dict[pathlib.Path, str]:
    """The hash of each file value of `columns` (nested in dataclasses, dicts and sequences),
    from one `put_blobs` call: a file with its `keys.path_hash`, a directory packed into `tmp`
    with None (the store hashes it). No call when there are no files."""
    found: dict[pathlib.Path, None] = {}

    def walk(v: Any) -> None:
        if v is None or type(v) in _EXACT:
            return
        if isinstance(v, pathlib.PurePath):
            found[pathlib.Path(v)] = None
        elif dataclasses.is_dataclass(v) and not isinstance(v, type):
            for f in dataclasses.fields(v):
                walk(getattr(v, f.name))
        elif isinstance(v, Mapping):
            for x in v.values():
                walk(x)
        elif isinstance(v, list | tuple | set | frozenset):
            for x in v:
                walk(x)

    for values in columns:
        for v in values:
            walk(v)
    # plan gap: a missing path is left out here, so a Path inside a pickled value stays a
    # pickle as today; a missing path a blob column needs fails in `_to_arrow_value`.
    paths = [p for p in found if p.exists()]
    if not paths:
        return {}
    sent = [_put_path(p, tmp) for p in paths]
    file_hashes = iter(keys.path_hashes([s for s, p in zip(sent, paths, strict=True) if s is p]))
    hashes = [next(file_hashes) if s is p else None for s, p in zip(sent, paths, strict=True)]
    return dict(zip(paths, put_blobs(sent, hashes), strict=True))


def _encode_general(
    name: str, values: list[Any], blobs: Mapping[pathlib.Path, str], hint: _Kind
) -> tuple[pa.Field, pa.Array]:
    k = hint
    for v in values:
        k = _merge(k, _hinted(v, hint))
    f = _field(name, k)
    if k.tag == "tensor":
        arr = tensors.encode_tensors(values, k.cls or "")
        return f.with_type(arr.type), arr
    if k.tag in ("array", "chunked"):
        arr = tensors.encode_arrays(values, k.tag, k.cls or "")
        return f.with_type(arr.type), arr
    arr = pa.array([_to_arrow_value(v, k, blobs) for v in values], type=f.type)
    return f, arr


_EXACT = {bool: "bool", int: "int", float: "float", str: "str"}


def _uniform_tag(values: list[Any], hint: _Kind) -> str | None:
    """The kind tag of a column whose non-None values all have one exact primitive type that
    `hint` agrees with; `None` when the general path decides."""
    types_ = set(map(type, values))
    types_.discard(type(None))
    if len(types_) != 1:
        return None
    tag = _EXACT.get(types_.pop())
    if tag is None or hint.tag not in ("null", tag):
        return None
    return tag


def _encode_uniform(name: str, values: list[Any], hint: _Kind) -> tuple[pa.Field, pa.Array] | None:
    """`encode` for columns of one primitive type, or of one dataclass whose fields are each of
    one primitive type: the same field and array, without per-value kind objects."""
    if not values:
        return None
    tag = _uniform_tag(values, hint)
    if tag is not None:
        f = _field(name, _Kind(tag))
        try:
            return f, pa.array(values, type=f.type)
        except (OverflowError, pa.ArrowInvalid):
            return None
    k = _uniform_dicts(values, hint)
    if k is not None:
        f = _field(name, k)
        try:
            return f, pa.array(values, type=f.type)
        except (OverflowError, pa.ArrowInvalid):
            return None
    k = _uniform_struct(values, hint)
    if k is None:
        return None
    f = _field(name, k)
    names = list(k.fields or {})
    rows = [
        None if v is None else dict(zip(names, (getattr(v, n) for n in names), strict=True)) for v in values
    ]
    try:
        return f, pa.array(rows, type=f.type)
    except (OverflowError, pa.ArrowInvalid):
        return None


def _uniform_dicts(values: list[Any], hint: _Kind) -> _Kind | None:
    """The struct kind of a column of plain dicts that all have the same str keys, each key
    holding one primitive type."""
    if hint.tag != "null" or type(values[0]) is not dict or not values[0]:
        return None
    keys = tuple(values[0])
    if not all(type(v) is dict and tuple(v) == keys for v in values):
        return None
    if not all(type(k) is str for k in keys):
        return None
    fields: dict[str, _Kind] = {}
    for k in keys:
        tag = _uniform_tag([v[k] for v in values], _NULL)
        if tag is None:
            return None
        fields[k] = _Kind(tag)
    return _Kind("struct", fields)


def _uniform_struct(values: list[Any], hint: _Kind) -> _Kind | None:
    types_ = set(map(type, values))
    types_.discard(type(None))
    if len(types_) != 1:
        return None
    cls = types_.pop()
    if not (dataclasses.is_dataclass(cls) and isinstance(cls, type)):
        return None
    if hint.tag != "null" and (hint.tag != "struct" or hint.cls != class_name(cls)):
        return None
    hints = _class_hints(cls)
    present = [v for v in values if v is not None]
    fields: dict[str, _Kind] = {}
    for fd in dataclasses.fields(cls):
        field_hint = hints.get(fd.name, _NULL)
        if hint.tag == "struct":
            outer = (hint.fields or {}).get(fd.name, _NULL)
            if outer.tag not in ("null", field_hint.tag):
                return None
        col = [getattr(v, fd.name) for v in present]
        tag = _uniform_tag(col, field_hint)
        if tag is None:
            if any(x is not None for x in col) or field_hint.tag in ("struct", "list", "map"):
                return None
            fields[fd.name] = field_hint
        else:
            fields[fd.name] = _Kind(tag)
    if hint.tag == "struct" and list(hint.fields or {}) != list(fields):
        return None
    return _Kind("struct", fields, cls=class_name(cls))


def encode_records(
    records: list[Mapping[str, Any]],
    put_blobs: Callable[[list[pathlib.Path], list[str | None]], list[str]],
    first: dict[str, pa.Array] | None = None,
    hints: Mapping[str, _Kind] | None = None,
) -> pa.RecordBatch:
    """A batch whose columns are the union of the records' keys (`first`: ready-made leading
    columns of the same length; `hints`: column kinds from the records' annotations). The
    files of every column go in one `put_blobs` call."""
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
    encoded: dict[str, tuple[pa.Field, pa.Array]] = {}
    general: list[tuple[str, list[Any], _Kind]] = []
    n = ""
    try:
        for n in names:
            if first and n in first:
                continue
            values, hint = [r.get(n) for r in records], (hints or {}).get(n, _NULL)
            fast = _encode_uniform(n, values, hint)
            if fast is not None:
                encoded[n] = fast
            else:
                general.append((n, values, hint))
        if general:
            with tempfile.TemporaryDirectory() as tmp:
                blobs = _gather([g[1] for g in general], pathlib.Path(tmp), put_blobs)
                for n, values, hint in general:
                    encoded[n] = _encode_general(n, values, blobs, hint)
    except _Unfit as e:
        raise _Unfit(f"column {n!r}: {e}") from None
    for n in names:
        if n in encoded:
            f, a = encoded[n]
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


DIRECTORY = ".fieldgraph-directory"


def _put_path(p: pathlib.Path, tmp: pathlib.Path) -> pathlib.Path:
    """The file to send for a path value: a file as it is; a directory packed into
    `tmp/<n>.tar` as one archive with fixed owners and times, so the same contents give the
    same blob."""
    if not p.is_dir():
        return p

    def fixed(info: tarfile.TarInfo) -> tarfile.TarInfo:
        info.mtime, info.uid, info.gid, info.uname, info.gname = 0, 0, 0, "", ""
        return info

    packed = tmp / f"{sum(1 for _ in tmp.iterdir())}.tar"
    with tarfile.open(packed, "w", format=tarfile.PAX_FORMAT) as tar:
        tar.addfile(fixed(tarfile.TarInfo(DIRECTORY)))
        for q in sorted(p.rglob("*")):
            info = fixed(tar.gettarinfo(q, arcname=q.relative_to(p).as_posix()))
            if info.isfile():
                with open(q, "rb") as f:
                    tar.addfile(info, f)
            else:
                tar.addfile(info)
    return packed


def _local_path(p: pathlib.Path) -> pathlib.Path:
    """The blob's file, or the directory it packs, unpacked once beside it."""
    with open(p, "rb") as f:
        head = f.read(512)
    if not head.startswith(DIRECTORY.encode() + b"\0") or head[257:262] != b"ustar":
        return p
    out = p.with_name(p.name + ".d")
    if not out.exists():
        tmp = pathlib.Path(tempfile.mkdtemp(dir=p.parent, prefix=f".{p.name}."))
        with tarfile.open(p) as tar:
            tar.extractall(tmp, filter="data")
        (tmp / DIRECTORY).unlink()
        try:
            os.rename(tmp, out)
        except OSError:
            shutil.rmtree(tmp, ignore_errors=True)
            if not out.exists():
                raise
    return out


def _load_class(name: str) -> Any:
    """The class `module:qualname` names, looked up again each time: an edited and reloaded
    module gives its new class."""
    module, _, qual = name.partition(":")
    try:
        obj: Any = sys.modules.get(module) or importlib.import_module(module)
        for part in qual.split("."):
            obj = getattr(obj, part)
    except (ImportError, AttributeError):
        return None
    return obj


def _needs_rebuild(f: pa.Field) -> bool:
    if f.metadata and (
        tensors.TENSOR in f.metadata
        or tensors.ARRAY in f.metadata
        or tensors.NPSCALAR in f.metadata
        or PICKLE in f.metadata
        or BLOB in f.metadata
        or CLASS in f.metadata
        or MAP in f.metadata
        or ENUM in f.metadata
        or UUID in f.metadata
        or DECIMAL in f.metadata
        or SEQ in f.metadata
    ):
        return True
    t = f.type
    if pa.types.is_struct(t):
        return True
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        return _needs_rebuild(t.value_field)
    return False


def decode(arr: pa.Array, f: pa.Field, blob_path: Callable[[str], str]) -> list[Any]:
    """Python values of one column."""
    meta = f.metadata or {}
    if tensors.TENSOR in meta:
        return tensors.decode_tensors(arr)
    if tensors.ARRAY in meta:
        return tensors.decode_arrays(arr, meta[tensors.ARRAY].decode())
    if tensors.NPSCALAR in meta:
        return tensors.decode_npscalars(arr, meta[tensors.NPSCALAR].decode())
    values = arr.to_pylist()
    if not _needs_rebuild(f):
        return values
    rebuild = _rebuilder(f, blob_path)
    return [None if v is None else rebuild(v) for v in values]


def _rebuilder(f: pa.Field, blob_path: Callable[[str], str]) -> Callable[[Any], Any]:
    """How to rebuild the values of one field, with its metadata and class looked up once (not
    per value). The returned function takes a non-None value."""
    meta = f.metadata or {}
    if tensors.TENSOR in meta:
        return tensors.rebuild
    if tensors.ARRAY in meta:
        value_type = f.type.value_type
        if meta[tensors.ARRAY] == b"chunked":
            return lambda v: pa.chunked_array([pa.array(v, type=value_type)])
        return lambda v: pa.array(v, type=value_type)
    if tensors.NPSCALAR in meta:
        dtype = meta[tensors.NPSCALAR].decode()
        return lambda v: tensors.npscalar(dtype, v)
    if PICKLE in meta:
        return cloudpickle.loads
    if BLOB in meta:
        return lambda v: _local_path(pathlib.Path(blob_path(v)))
    if UUID in meta:
        return uuid.UUID
    if DECIMAL in meta:
        return decimal.Decimal
    if ENUM in meta:
        cls = _load_class(meta[ENUM].decode())
        return (lambda v: cls[v]) if isinstance(cls, type) and issubclass(cls, enum.Enum) else (lambda v: v)
    t = f.type
    if MAP in meta:
        entry = t.value_type
        key, sub = _optional(entry.field("key"), blob_path), _optional(entry.field("value"), blob_path)
        return lambda v: {key(e["key"]): sub(e["value"]) for e in v}
    if SEQ in meta:
        make = {b"tuple": tuple, b"set": set, b"frozenset": frozenset}[meta[SEQ]]
        sub = _optional(t.value_field, blob_path)
        return lambda v: make(sub(x) for x in v)
    if pa.types.is_struct(t):
        subs = [(t.field(i).name, _optional(t.field(i), blob_path)) for i in range(t.num_fields)]
        cls = _load_class(meta[CLASS].decode()) if CLASS in meta else None
        if cls is None or not dataclasses.is_dataclass(cls):
            return lambda v: {n: sub(v.get(n)) for n, sub in subs}
        init = {x.name for x in dataclasses.fields(cls) if x.init}
        kept = [(n, sub) for n, sub in subs if n in init]
        present = {n for n, _ in subs}
        # Storage drops fields that were None in every row of a commit: they read as None.
        missing = {
            x.name: None
            for x in dataclasses.fields(cls)
            if x.init
            and x.name not in present
            and x.default is dataclasses.MISSING
            and x.default_factory is dataclasses.MISSING
        }
        return lambda v: cls(**{n: sub(v.get(n)) for n, sub in kept}, **missing)
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        sub = _optional(t.value_field, blob_path)
        return lambda v: [sub(x) for x in v]
    return lambda v: v


def _optional(f: pa.Field, blob_path: Callable[[str], str]) -> Callable[[Any], Any]:
    if not _needs_rebuild(f):
        return lambda v: v
    rebuild = _rebuilder(f, blob_path)
    return lambda v: None if v is None else rebuild(v)


def decode_batch(batch: pa.RecordBatch, blob_path: Callable[[str], str]) -> dict[str, list[Any]]:
    """Python values of every column. A tensor column with GPU handles next to it gets the
    GPU originals this process can open (each handle is used exactly once, here)."""
    names = set(batch.schema.names)
    out: dict[str, list[Any]] = {}
    for i, f in enumerate(batch.schema):
        if f.name.startswith(tensors.HANDLES):
            continue
        values = decode(batch.column(i), f, blob_path)
        if tensors.HANDLES + f.name in names:
            tensors.open_handles(values, batch.column(tensors.HANDLES + f.name))
        out[f.name] = values
    return out
