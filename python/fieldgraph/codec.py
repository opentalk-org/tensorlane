"""Python values ↔ Arrow (scalars, lists, records, maps, dataclasses, tensors, blobs, CUDA refs).

Field metadata `fg` tags `tensor:numpy`/`tensor:torch` (CUDA tensors as `uint64` device refs with
`fg.device=1`), `blob` (`Path`, O-D3) and `record:<module>:<qualname>`.
"""

import dataclasses
import datetime as dt
import decimal
import functools
import importlib
import itertools
import sys
import types
import typing
from collections.abc import Callable, Mapping
from operator import attrgetter, itemgetter, methodcaller
from pathlib import Path, PurePath

import numpy as np
import pyarrow as pa
from pyarrow import types as pt

from fieldgraph import blob, tensor
from fieldgraph.blob import MAIN

TAG, DEVICE = b"fg", b"fg.device"
BLOB = pa.struct([("hash", pa.string()), ("name", pa.string()), ("at", pa.binary(16))])  # O-D3
_LEAVES = (bool, int, float, str, bytes, dt.date, dt.time, dt.timedelta, decimal.Decimal, np.generic)
_SCALARS = {bool: pa.bool_(), int: pa.int64(), float: pa.float64(), str: pa.string(), bytes: pa.binary()}
_BY_PA = {v: k for k, v in _SCALARS.items()}
_NUM_KINDS = ((bool, np.bool_), "b"), ((int, np.integer), "i"), ((float, np.floating), "f")
_NUM_TYPES = {frozenset("b"): pa.bool_(), frozenset("i"): pa.int64()}
_NUM_TYPES |= {frozenset(k): pa.float64() for k in ("f", "if")}
_torch, _tensor, _host, _dtype = tensor.is_torch, tensor.is_tensor, tensor.host, tensor.dtype


def _tag(field: pa.Field) -> str:
    return (field.metadata or {}).get(TAG, b"").decode()


def _buf(dt: pa.DataType, n: int, *bufs) -> pa.Array:
    return pa.Array.from_buffers(dt, n, [None, *(pa.py_buffer(b) for b in bufs)])


def ipc(batch: pa.RecordBatch) -> bytes:
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, batch.schema) as w:
        w.write_batch(batch)
    return sink.getvalue().to_pybytes()


def type_tag(cls: type) -> str:
    """The record type of a yield, as `Table.of` selects it (K13)."""
    mod = "__main__" if cls.__module__ == MAIN else cls.__module__
    if dataclasses.is_dataclass(cls):
        return f"record:{mod}:{cls.__qualname__}"
    return cls.__qualname__ if mod == "builtins" else f"{mod}:{cls.__qualname__}"


def _fast_array(values: list, t: type) -> pa.Array | None:
    """Builds a primitive/string/binary Arrow array via buffers (avoids PyArrow's lazy pandas import)."""
    n = len(values)
    if t is int or t is float:
        try:
            return _buf(_SCALARS[t], n, np.asarray(values, np.int64 if t is int else np.float64))
        except OverflowError:
            return None
    if t is bool:
        return _buf(pa.bool_(), n, np.packbits(np.asarray(values, np.uint8), bitorder="little"))
    if t is str or t is bytes:
        bs = [s.encode() for s in values] if t is str else values
        data = b"".join(bs)
        if len(data) >= 1 << 31:
            return None
        offs = np.empty(n + 1, np.int32)
        offs[0] = 0
        np.cumsum([len(b) for b in bs], out=offs[1:])
        return _buf(_SCALARS[t], n, offs, data)
    return None


def encode(
    columns: Mapping[str, list | np.ndarray],
    blobs: dict | None = None,
    devices: list | None = None,
    declared: Mapping[str, pa.Field | None] | None = None,
) -> pa.RecordBatch:
    """Encodes named columns; `blobs` collects new blobs, `devices` CUDA `DeviceRef`s (None: host)."""
    fields, arrays = [], []
    for name, values in columns.items():
        t = type(values[0]) if type(values) is list and values else None
        if t in _SCALARS and set(map(type, values)) == {t}:  # homogeneous scalar list: one C pass
            arr = _fast_array(values, t) or pa.array(values)
            arrays.append(arr), fields.append(pa.field(name, arr.type))
            continue
        cuda = devices is not None and not _tensor(values) and any(v is not None for v in values)
        if cuda and all(v is None or tensor.is_cuda(v) for v in values):  # all-null stays null
            refs = [None if v is None else tensor.export(v) for v in values]
            devices.extend(r for r in refs if r is not None)
            arrays.append(pa.array([r and r["id"] for r in refs], pa.uint64()))
            field = pa.field(name, pa.uint64(), metadata={TAG: b"tensor:torch", DEVICE: b"1"})
        elif _tensor(values) and len(values.shape) > 1:  # uniform: rows of one stacked array
            rows = _host(values)
            field = _tensor_field(name, rows.dtype, _torch(values), rows.ndim == 2)
            arrays.append(tensor.stacked(rows, field.type))
        elif isinstance(values, np.ndarray):
            if values.ndim == 1 and values.dtype.kind in "biuf":
                c = np.ascontiguousarray(values)
                at = pa.from_numpy_dtype(c.dtype)
                raw = np.packbits(c.view(np.uint8), bitorder="little") if at == pa.bool_() else c
                arr = _buf(at, len(c), raw)
            else:
                arr = pa.array(values)
            arrays.append(arr)
            field = pa.field(name, arr.type)
        else:
            vals = values if type(values) is list else list(values)
            hint = declared.get(name) if declared else None
            field = _fill(_field(name, vals, name, hint and hint.type), hint)
            arrays.append(_build(vals, field, blobs))
        fields.append(field)
    return pa.RecordBatch.from_arrays(arrays, schema=pa.schema(fields))


def declared(hint, name: str = "value") -> pa.Field | None:
    """The field annotation `hint` declares, as `_field` infers it; None for tensors, `Any`, unions."""
    args, origin = [a for a in typing.get_args(hint) if a is not type(None)], typing.get_origin(hint)
    if origin in (typing.Union, types.UnionType):
        return declared(args[0], name) if len(args) == 1 else None
    if hint in _SCALARS:
        return pa.field(name, _SCALARS[hint])
    if isinstance(hint, type) and issubclass(hint, PurePath):
        return pa.field(name, BLOB, metadata={TAG: b"blob"})
    if origin is list and args:
        item = declared(args[0], "item")
        return item and pa.field(name, pa.list_(item))
    if origin in (dict, Mapping):
        key, val = (declared(a, n) for a, n in zip(args or (None, None), ("key", "value"), strict=True))
        return pa.field(name, pa.map_(key.type if key else pa.string(), val or pa.field("value", pa.null())))
    if dataclasses.is_dataclass(hint):
        hints = typing.get_type_hints(hint)
        children = [declared(hints[f.name], f.name) for f in dataclasses.fields(hint)]
        if not any(c is None for c in children):
            return pa.field(name, pa.struct(children), metadata={TAG: type_tag(hint).encode()})
    return None


def _fill(inferred: pa.Field, decl: pa.Field | None) -> pa.Field:
    t, d = inferred.type, decl and decl.type
    if d is None:
        return inferred
    if pt.is_null(t):
        return decl.with_name(inferred.name)
    if pt.is_struct(t) and pt.is_struct(d):
        t = pa.struct([_fill(f, d.field(f.name) if d.get_field_index(f.name) >= 0 else None) for f in t])
    elif pt.is_list(t) and pt.is_list(d):
        t = pa.list_(_fill(t.value_field, d.value_field))
    elif pt.is_map(t) and pt.is_map(d):
        t = pa.map_(t.key_type, _fill(t.item_field, d.item_field))
    return inferred.with_type(t)


def columns(rows: list) -> dict[str, list]:
    """Records (mappings, or objects whose attributes are the fields) as named columns."""
    if not all(type(r) is dict for r in rows):
        rows = [r if isinstance(r, Mapping) else vars(r) for r in rows]
    return {n: list(map(methodcaller("get", n), rows)) for n in dict.fromkeys(_flat(rows))}


def _flat(lists) -> list:
    return list(itertools.chain.from_iterable(lists))


def encode_rows(rows: list, blobs: dict | None = None) -> pa.RecordBatch:
    return encode(columns(rows), blobs)


def _category(v):
    if isinstance(v, PurePath):
        return "path"
    if isinstance(v, list | tuple):
        return "list"
    if _tensor(v):
        return ("tensor", _dtype(v))
    return v.type if isinstance(v, pa.Scalar) else dict if isinstance(v, dict) else type(v)


def _tensor_field(n: str, dt: np.dtype, th: bool, vec: bool) -> pa.Field:
    return pa.field(n, tensor.storage(dt, vec), metadata={TAG: b"tensor:torch" if th else b"tensor:numpy"})


def _field(name: str, values: list, path: str, hint: pa.DataType | None = None) -> pa.Field:
    present = [v for v in values if v is not None]
    if not present:
        return pa.field(name, pa.null())
    first, kinds = present[0], set(map(type, present))
    if len(kinds) == 1 and issubclass(type(first), _LEAVES):
        return pa.field(name, _SCALARS.get(type(first)) or pa.array([first]).type)
    if len(kinds) == 1 and _tensor(first) and len({v.dtype for v in present}) == 1:
        return _tensor_field(name, _dtype(first), _torch(first), all(v.ndim == 1 for v in present))
    if len(kinds) > 1:
        nk = lambda v: next((k for ts, k in _NUM_KINDS if isinstance(v, ts)), None)
        if (number := _NUM_TYPES.get(frozenset(map(nk, present)))) is not None:
            return pa.field(name, number)
    kind = _category(first)
    if (odd := next((v for v in present if _category(v) != kind), None)) is not None:
        msg = f"cannot encode {type(odd).__qualname__} in {path}: {type(first).__qualname__} came first"
        raise TypeError(msg)
    if kind == "path":
        return pa.field(name, BLOB, metadata={TAG: b"blob"})
    if kind == "list":
        try:
            item = hint.value_type if hint is not None and pt.is_list(hint) else None
            return pa.field(name, pa.list_(_field("item", _flat(present), f"{path}[]", item)))
        except TypeError:  # mixed items: positional fields as a List template (K10)
            if len({len(v) for v in present}) != 1:
                raise
            ig = itemgetter
            items = [_field(str(i), list(map(ig(i), present)), f"{path}[{i}]") for i in range(len(first))]
            tagged = [f.with_metadata({**(f.metadata or {}), b"fg.template": b"list"}) for f in items]
            return pa.field(name, pa.struct(tagged))
    if kind is dict:
        keys, mapped = _field("key", _flat(present), f"{path}.key"), hint is not None and pt.is_map(hint)
        if not mapped and (pt.is_string(keys.type) or pt.is_null(keys.type)):
            sub = {f.name: f.type for f in hint} if hint is not None and pt.is_struct(hint) else {}
            ks = dict.fromkeys(_flat(present))
            fs = [_field(k, _child(present, methodcaller("get", k)), f"{path}.{k}", sub.get(k)) for k in ks]
            return pa.field(name, pa.struct(fs))
        vals = _flat(map(methodcaller("values"), present))
        items = _field("value", vals, f"{path}[]", hint.item_type if mapped else None)
        return pa.field(name, pa.map_(pa.string() if pt.is_null(keys.type) else keys.type, items))
    if isinstance(kind, tuple):
        return _tensor_field(name, kind[1], _torch(first), all(v.ndim == 1 for v in present))
    if isinstance(kind, pa.DataType):
        return pa.field(name, kind)
    if dataclasses.is_dataclass(first):
        cls, hints = type(first), _hints(type(first))
        fs = [f.name for f in dataclasses.fields(cls)]
        children = [_field(n, list(map(attrgetter(n), present)), f"{path}.{n}", hints.get(n)) for n in fs]
        return pa.field(name, pa.struct(children), metadata={TAG: type_tag(cls).encode()})
    raise TypeError(f"cannot encode {type(first).__qualname__} in {path}")


def _offsets(lengths: list[int]) -> pa.Array:
    a = np.concatenate([[0], np.cumsum(lengths, dtype=np.int64)]).astype(np.int32)
    return _buf(pa.int32(), len(a), a)


def _mask(values: list) -> pa.Array | None:
    if not any(v is None for v in values):
        return None
    bits = np.packbits(np.fromiter((v is None for v in values), np.uint8, len(values)), bitorder="little")
    return _buf(pa.bool_(), len(values), bits)


def _build(values: list, field: pa.Field, blobs: dict | None) -> pa.Array:
    t, tag = field.type, _tag(field)
    if not tag and t == pa.null():
        return pa.nulls(len(values), pa.null())
    py = None if tag or not values else _BY_PA.get(t)
    if py and all(type(v) is py for v in values) and (fast := _fast_array(values, py)) is not None:
        return fast
    if not (tag or pt.is_nested(t)):
        return pa.array(values, t)
    present, mask = [v for v in values if v is not None], _mask(values)
    if tag.startswith("tensor"):
        return tensor.build(values, present, t, mask)
    if tag == "blob":
        return pa.array([None if v is None else blob.cell(v, blobs) for v in values], BLOB)
    if pt.is_struct(t):
        if not len(t):
            return pa.array([None if v is None else {} for v in values], t)
        if _template(t):
            getters = [itemgetter(int(f.name)) for f in t]
        elif isinstance(next(iter(present), None), Mapping):
            getters = [methodcaller("get", f.name) for f in t]
        else:
            getters = [attrgetter(f.name) for f in t]
        children = [_build(_child(values, g), f, blobs) for g, f in zip(getters, t, strict=True)]
        return pa.StructArray.from_arrays(children, fields=list(t), mask=mask)
    if pt.is_map(t):
        keys, at = _build(_flat(present), t.key_field, blobs), _offsets([len(v or ()) for v in values])
        items = _build(_flat(map(methodcaller("values"), present)), t.item_field, blobs)
        return pa.MapArray.from_arrays(at, keys, items, type=t, mask=mask)
    if pt.is_list(t):
        child, at = _build(_flat(present), t.value_field, blobs), _offsets([len(v or ()) for v in values])
        return pa.ListArray.from_arrays(at, child, type=t, mask=mask)
    return pa.array(values, t)


@functools.cache
def _hints(cls: type) -> dict[str, pa.DataType | None]:
    try:
        hints = typing.get_type_hints(cls)
    except Exception:  # noqa: BLE001 (an unresolvable annotation declares nothing)
        return {}
    return {name: getattr(declared(hint, name), "type", None) for name, hint in hints.items()}


def _child(values: list, get: Callable) -> list:
    return [None if v is None else get(v) for v in values]


def decode(
    batch: pa.RecordBatch,
    blob: Callable[[str, bytes | None, str | None], Path] | None = None,
    device: Callable[[int], object] | None = None,
) -> list[dict]:
    """The rows of `batch`; `blob(hash, at, name)` gives a blob's path, `device(id)` a device tensor."""
    if all(_plain(f) for f in batch.schema):
        return batch.to_pylist()
    cols = decode_columns(batch, blob, device)
    return [dict(zip(cols, row, strict=True)) for row in zip(*cols.values(), strict=True)]


def decode_columns(batch: pa.RecordBatch, blob=None, device=None) -> dict[str, list]:
    return {f.name: _decode(batch.column(i), f, blob, device) for i, f in enumerate(batch.schema)}


def _values(arr: pa.Array) -> pa.Array:
    start, end = arr.offsets[0].as_py(), arr.offsets[-1].as_py()
    return arr.values.slice(start, end - start)


def _split(values: list, arr: pa.Array) -> list:
    cuts = arr.offsets.to_numpy() - arr.offsets[0].as_py()
    return [None if n else values[cuts[i] : cuts[i + 1]] for i, n in enumerate(arr.is_null().to_pylist())]


def _template(t: pa.StructType) -> bool:
    return next(((f.metadata or {}).get(b"fg.template") for f in t), None) == b"list"


def _plain(field: pa.Field) -> bool:
    t = field.type
    return not _tag(field) and (not pt.is_nested(t) or pt.is_list(t) and _plain(t.value_field))


def _decode(arr: pa.Array, field: pa.Field, blob, device=None) -> list:
    t, tag = arr.type, _tag(field)
    if _plain(field):
        return arr.to_pylist()
    if (field.metadata or {}).get(DEVICE) == b"1":
        return [None if i is None else device(i) for i in arr.to_pylist()]
    if tag.startswith("tensor"):
        return tensor.decode(arr, tag == "tensor:torch")
    if tag == "blob":
        return [None if b is None else blob(b["hash"], b["at"], b["name"]) for b in arr.to_pylist()]
    if pt.is_struct(t):
        cols = arr.flatten()
        plain_tpl = not arr.null_count and _template(t) and cols and pt.is_primitive(t[0].type)
        if plain_tpl and all(
            f.type == t[0].type and not c.null_count and not _tag(f) for c, f in zip(cols, t)
        ):
            return np.column_stack([c.to_numpy() for c in cols]).tolist()
        nulls, children = (
            arr.is_null().to_pylist(),
            [_decode(c, f, blob) for c, f in zip(cols, t, strict=True)],
        )
        make = _record(tag) if tag.startswith("record:") else dict
        rows = zip(*children, strict=True) if children else itertools.repeat(())
        if _template(t):
            return [None if n else list(row) for n, row in zip(nulls, rows)]
        return [None if n else make(**dict(zip(t.names, row))) for n, row in zip(nulls, rows)]
    if pt.is_map(t):
        keys, items = _values(arr).flatten()
        pairs = list(zip(_decode(keys, t.key_field, blob), _decode(items, t.item_field, blob), strict=True))
        return [None if p is None else dict(p) for p in _split(pairs, arr)]
    if pt.is_list(t):
        return _split(_decode(_values(arr), t.value_field, blob), arr)
    return arr.to_pylist()


@functools.cache
def _record(tag: str) -> type:
    _, mod, qual = tag.split(":")
    mod = MAIN if mod == "__main__" and MAIN in sys.modules else mod
    try:
        return functools.reduce(getattr, qual.split("."), importlib.import_module(mod))
    except ModuleNotFoundError:
        if mod.startswith("_fg_lane_"):
            return dict
        raise
