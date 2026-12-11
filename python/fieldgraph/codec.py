"""Python values ↔ Arrow (scalars, lists, records, maps, dataclasses, tensors, blobs, CUDA refs).

Field metadata `fg` tags `tensor:numpy`/`tensor:torch` (CUDA tensors as `uint64` device refs with
`fg.device=1`), `blob` (`Path`, O-D3) and `record:<module>:<qualname>`.
"""

import dataclasses
import datetime as dt
import decimal
import functools
import itertools
import types
import typing
from collections.abc import Mapping
from operator import attrgetter, itemgetter, methodcaller
from pathlib import PurePath

import numpy as np
import pyarrow as pa
from pyarrow import types as pt

from fieldgraph import blob, tensor
from fieldgraph.blob import MAIN
from fieldgraph.codec_decode import (
    DEVICE,
    TAG,
    _plain,  # noqa: F401
    _tag,
    _template,
    decode,  # noqa: F401
    decode_columns,  # noqa: F401
    shred_flat_structs,  # noqa: F401
    unshred_flat_structs,  # noqa: F401
)

BLOB = pa.struct([("hash", pa.string()), ("name", pa.string()), ("at", pa.binary(16))])  # O-D3
BYTES_BLOB = pa.struct(
    [
        ("hash", pa.string()),
        ("name", pa.string()),
        ("inline", pa.binary()),
        ("at", pa.binary(16)),
    ]
)
_LEAVES = (bool, int, float, str, bytes, dt.date, dt.time, dt.timedelta, decimal.Decimal, np.generic)
_SCALARS = {bool: pa.bool_(), int: pa.int64(), float: pa.float64(), str: pa.string(), bytes: pa.binary()}
_BY_PA = {v: k for k, v in _SCALARS.items()}
_NUM_KINDS = ((bool, np.bool_), "b"), ((int, np.integer), "i"), ((float, np.floating), "f")
_NUM_TYPES = {frozenset("b"): pa.bool_(), frozenset("i"): pa.int64()}
_NUM_TYPES |= {frozenset(k): pa.float64() for k in ("f", "if")}
_torch, _tensor, _host, _dtype = tensor.is_torch, tensor.is_tensor, tensor.host, tensor.dtype


def _buf(dt: pa.DataType, n: int, *bufs) -> pa.Array:
    return pa.Array.from_buffers(dt, n, [None, *(pa.py_buffer(b) for b in bufs)])


def ipc(batch: pa.RecordBatch) -> bytes:
    with pa.ipc.new_stream(sink := pa.BufferOutputStream(), batch.schema) as w:
        w.write_batch(batch)
    return sink.getvalue().to_pybytes()


def type_tag(cls: type) -> str:
    """The record type of a yield, as `Table.of` selects it (K13)."""
    mod = "__main__" if cls.__module__ == MAIN else cls.__module__
    if dataclasses.is_dataclass(cls):
        return f"record:{mod}:{cls.__qualname__}"
    return cls.__qualname__ if mod == "builtins" else f"{mod}:{cls.__qualname__}"


def _fast_array(values: list, t: type) -> pa.Array | None:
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
        if len(data := b"".join(bs)) >= 1 << 31:
            return None
        offs = np.empty(n + 1, np.int32)
        offs[0] = 0
        np.cumsum(np.fromiter(map(len, bs), dtype=np.int32, count=n), out=offs[1:])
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
        hint = declared.get(name) if declared else None
        t = type(values[0]) if type(values) is list and values else None
        alt = hint is not None and (pt.is_string_view(hint.type) or pt.is_dictionary(hint.type))
        if t in _SCALARS and not alt and set(map(type, values)) == {t}:  # homogeneous scalar list: one C pass
            if t is bytes and blobs is not None and any(len(v) > blob.BLOB_INLINE_MAX for v in values):
                field = pa.field(name, BYTES_BLOB, metadata={TAG: b"bytes_blob"})
                arrays.append(_build(values, field, blobs)), fields.append(field)
                continue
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
                c, at = np.ascontiguousarray(values), pa.from_numpy_dtype(values.dtype)
                raw = np.packbits(c.view(np.uint8), bitorder="little") if at == pa.bool_() else c
                arr = _buf(at, len(c), raw)
            else:
                arr = pa.array(values)
            arrays.append(arr)
            field = pa.field(name, arr.type)
        else:
            vals = values if type(values) is list else list(values)
            field = _fill(_field(name, vals, name, hint and hint.type, blobs is not None), hint)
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
        return (item := declared(args[0], "item")) and pa.field(name, pa.list_(item))
    if origin in (dict, Mapping):
        key, val = (declared(a, n) for a, n in zip(args or (None, None), ("key", "value"), strict=True))
        return pa.field(name, pa.map_(key.type if key else pa.string(), val or pa.field("value", pa.null())))
    if dataclasses.is_dataclass(hint):
        hints = typing.get_type_hints(hint)
        if all(children := [declared(hints[f.name], f.name) for f in dataclasses.fields(hint)]):
            return pa.field(name, pa.struct(children), metadata={TAG: type_tag(hint).encode()})
    return None


def _fill(inferred: pa.Field, decl: pa.Field | None) -> pa.Field:
    t, d = inferred.type, decl and decl.type
    if d is None:
        return inferred
    if pt.is_null(t) or (pt.is_string(t) and (pt.is_string_view(d) or pt.is_dictionary(d))):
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
    if rows and type(rows[0]) is dict and set(map(type, rows)) == {dict}:
        keys = rows[0].keys()
        if set(map(len, rows)) == {len(keys)}:
            try:
                return {k: list(map(itemgetter(k), rows)) for k in keys}
            except KeyError:
                pass
    if not all(type(r) is dict for r in rows):
        rows = [r if isinstance(r, Mapping) else vars(r) for r in rows]
    return {n: list(map(methodcaller("get", n), rows)) for n in dict.fromkeys(_flat(rows))}


def _flat(lists) -> list:
    return list(itertools.chain.from_iterable(lists))


def encode_rows(rows: list, blobs: dict | None = None) -> pa.RecordBatch:
    if blobs is None and rows and type(rows[0]) is dict:
        from fieldgraph import _native

        if (fast := _native.encode_dicts(rows)) is not None:
            return fast
    return encode(columns(rows), blobs)


def _category(v):
    if isinstance(v, PurePath | list | tuple):
        return "path" if isinstance(v, PurePath) else "list"
    return (
        ("tensor", _dtype(v))
        if _tensor(v)
        else (v.type if isinstance(v, pa.Scalar) else dict if isinstance(v, dict) else type(v))
    )


def _tensor_field(n: str, dt: np.dtype, th: bool, vec: bool) -> pa.Field:
    return pa.field(n, tensor.storage(dt, vec), metadata={TAG: b"tensor:torch" if th else b"tensor:numpy"})


def _field(
    name: str, values: list, path: str, hint: pa.DataType | None = None, offload: bool = False
) -> pa.Field:
    present = [v for v in values if v is not None]
    if not present:
        return pa.field(name, pa.null())
    first, kinds = present[0], set(map(type, present))
    if len(kinds) == 1 and issubclass(type(first), _LEAVES):
        if type(first) is bytes and offload and any(len(v) > blob.BLOB_INLINE_MAX for v in present):
            return pa.field(name, BYTES_BLOB, metadata={TAG: b"bytes_blob"})
        return pa.field(name, _SCALARS.get(type(first)) or pa.array([first]).type)
    if len(kinds) == 1 and _tensor(first) and len({v.dtype for v in present}) == 1:
        return _tensor_field(name, _dtype(first), _torch(first), all(v.ndim == 1 for v in present))
    if len(kinds) > 1:
        nk = lambda v: next((k for ts, k in _NUM_KINDS if isinstance(v, ts)), None)
        if (number := _NUM_TYPES.get(frozenset(map(nk, present)))) is not None:
            return pa.field(name, number)
    kind = _category(first)
    if (odd := next((v for v in present if _category(v) != kind), None)) is not None:
        raise TypeError(
            f"cannot encode {type(odd).__qualname__} in {path}: {type(first).__qualname__} came first"
        )
    if kind == "path":
        return pa.field(name, BLOB, metadata={TAG: b"blob"})
    if kind == "list":
        try:
            item = hint.value_type if hint is not None and pt.is_list(hint) else None
            return pa.field(name, pa.list_(_field("item", _flat(present), f"{path}[]", item, offload)))
        except TypeError:  # mixed items: positional fields as a List template (K10)
            if len({len(v) for v in present}) != 1:
                raise
            items = [
                _field(str(i), list(map(itemgetter(i), present)), f"{path}[{i}]", offload=offload)
                for i in range(len(first))
            ]
            return pa.field(
                name,
                pa.struct([f.with_metadata({**(f.metadata or {}), b"fg.template": b"list"}) for f in items]),
            )
    if kind is dict:
        keys, mapped = _field("key", _flat(present), f"{path}.key"), hint is not None and pt.is_map(hint)
        if not mapped and (pt.is_string(keys.type) or pt.is_string_view(keys.type) or pt.is_null(keys.type)):
            sub = {f.name: f.type for f in hint} if hint is not None and pt.is_struct(hint) else {}
            return pa.field(
                name,
                pa.struct(
                    [
                        _field(k, [v.get(k) for v in present], f"{path}.{k}", sub.get(k), offload)
                        for k in dict.fromkeys(_flat(present))
                    ]
                ),
            )
        vals = _flat(map(methodcaller("values"), present))
        items = _field("value", vals, f"{path}[]", hint.item_type if mapped else None, False)
        return pa.field(name, pa.map_(pa.string() if pt.is_null(keys.type) else keys.type, items))
    if isinstance(kind, tuple):
        return _tensor_field(name, kind[1], _torch(first), all(v.ndim == 1 for v in present))
    if isinstance(kind, pa.DataType):
        return pa.field(name, kind)
    if dataclasses.is_dataclass(first):
        cls, hints = type(first), _hints(type(first))
        children = [
            _field(
                f.name,
                list(map(attrgetter(f.name), present)),
                f"{path}.{f.name}",
                hints.get(f.name),
                offload,
            )
            for f in dataclasses.fields(cls)
        ]
        return pa.field(name, pa.struct(children), metadata={TAG: type_tag(cls).encode()})
    raise TypeError(f"cannot encode {type(first).__qualname__} in {path}")


def _offsets(lengths: list[int]) -> pa.Array:
    a = np.concatenate([[0], np.cumsum(lengths, dtype=np.int64)]).astype(np.int32)
    return _buf(pa.int32(), len(a), a)


def _build(values: list, field: pa.Field, blobs: dict | None) -> pa.Array:
    t, tag = field.type, _tag(field)
    if not tag and t == pa.null():
        return pa.nulls(len(values), pa.null())
    py = None if tag or not values else _BY_PA.get(t)
    if py and set(map(type, values)) == {py} and (fast := _fast_array(values, py)) is not None:
        return fast
    if not (tag or pt.is_nested(t)):
        a = pa.array(values, t.value_type).dictionary_encode() if pt.is_dictionary(t) else pa.array(values, t)
        return a if a.type == t else a.cast(t)
    present, mask = [v for v in values if v is not None], None
    if len(present) < len(values):
        mask = _buf(
            pa.bool_(),
            len(values),
            np.packbits(np.fromiter((v is None for v in values), np.uint8, len(values)), bitorder="little"),
        )
    if tag.startswith("tensor"):
        return tensor.build(values, present, t, mask)
    if tag == "blob":
        return pa.array([None if v is None else blob.cell(v, blobs) for v in values], BLOB)
    if tag == "bytes_blob":
        return pa.array([None if v is None else blob.bytes_cell(v, blobs) for v in values], BYTES_BLOB)
    if pt.is_struct(t):
        if not len(t):
            return pa.array([None if v is None else {} for v in values], t)
        tmpl, m = _template(t), isinstance(next(iter(present), None), Mapping)
        kids = [
            _build(
                [
                    None
                    if v is None
                    else (
                        itemgetter(int(f.name))
                        if tmpl
                        else methodcaller("get", f.name)
                        if m
                        else attrgetter(f.name)
                    )(v)
                    for v in values
                ],
                f,
                blobs,
            )
            for f in t
        ]
        return pa.StructArray.from_arrays(kids, fields=list(t), mask=mask)
    if pt.is_map(t):
        return pa.MapArray.from_arrays(
            _offsets([len(v or ()) for v in values]),
            _build(_flat(present), t.key_field, blobs),
            _build(_flat(map(methodcaller("values"), present)), t.item_field, blobs),
            type=t,
            mask=mask,
        )
    if pt.is_list(t):
        return pa.ListArray.from_arrays(
            _offsets([len(v or ()) for v in values]),
            _build(_flat(present), t.value_field, blobs),
            type=t,
            mask=mask,
        )
    return pa.array(values, t)


@functools.cache
def _hints(cls: type) -> dict[str, pa.DataType | None]:
    try:
        hints = typing.get_type_hints(cls)
    except Exception:  # noqa: BLE001 (an unresolvable annotation declares nothing)
        return {}
    return {name: getattr(declared(hint, name), "type", None) for name, hint in hints.items()}
