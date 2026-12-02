"""Python values ↔ Arrow.

Plain Arrow types: scalars by pyarrow's inference, list/tuple → list, dict → a record (struct over
its keys' union) or a map (declared `dict[K, V]`/`Mapping[K, V]`, or non-string keys), dataclass →
struct; a pyarrow scalar keeps its type. A value's type never depends on its batch. Field metadata
`fg` says what Arrow cannot: `tensor:numpy`/`tensor:torch` (`tensor.py`; CUDA tensors as `uint64`
device-ref ids with `fg.device` = 1), `blob` (a `Path` as hash, name and pack location, O-D3) and
`record:<module>:<qualname>`. An ndarray column and a list of values encode to equal arrays.
Cell keys hash these arrays in Rust (`_native.value_keys`, crates/fg-logic `keys.rs`).
"""

import dataclasses
import datetime as dt
import decimal
import functools
import importlib
import itertools
import operator
import pathlib
import sys
import types
import typing
from collections.abc import Callable, Mapping

import numpy as np
import pyarrow as pa

from fieldgraph import blob, tensor
from fieldgraph.blob import MAIN

TAG, DEVICE = b"fg", b"fg.device"
BLOB = pa.struct([("hash", pa.string()), ("name", pa.string()), ("at", pa.binary(16))])  # O-D3
_LEAVES = (bool, int, float, str, bytes, dt.date, dt.time, dt.timedelta, decimal.Decimal, np.generic)
_torch, _tensor, _host, _dtype = tensor.is_torch, tensor.is_tensor, tensor.host, tensor.dtype


def _tag(field: pa.Field) -> str:
    return (field.metadata or {}).get(TAG, b"").decode()


def ipc(batch: pa.RecordBatch) -> bytes:
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, batch.schema) as w:
        w.write_batch(batch)
    return sink.getvalue().to_pybytes()


def type_tag(cls: type) -> str:
    """The record type of a yield, as `Table.of` selects it (K13)."""
    module = "__main__" if cls.__module__ == MAIN else cls.__module__
    if dataclasses.is_dataclass(cls):
        return f"record:{module}:{cls.__qualname__}"
    return cls.__qualname__ if module == "builtins" else f"{module}:{cls.__qualname__}"


def encode(
    columns: Mapping[str, list | np.ndarray],
    blobs: dict | None = None,
    devices: list | None = None,
    declared: Mapping[str, pa.Field | None] = {},
) -> pa.RecordBatch:
    """Encodes named columns; `blobs` collects new blobs, `devices` CUDA `DeviceRef`s (None: host)."""
    fields, arrays = [], []
    for name, values in columns.items():
        if (
            type(values) is list
            and values
            and (t := type(values[0])) in (bool, int, float, str)
            and set(map(type, values)) == {t}
        ):  # homogeneous scalar list: one C pass, no copies
            arrays.append(pa.array(values))
            fields.append(pa.field(name, arrays[-1].type))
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
            arrays.append(pa.array(values))
            field = pa.field(name, arrays[-1].type)
        else:
            vals = values if type(values) is list else list(values)
            hint = declared.get(name)
            field = _fill(_field(name, vals, name, hint and hint.type), hint)
            arrays.append(_build(vals, field, blobs))
        fields.append(field)
    return pa.RecordBatch.from_arrays(arrays, schema=pa.schema(fields))


_SCALARS = {bool: pa.bool_(), int: pa.int64(), float: pa.float64(), str: pa.string(), bytes: pa.binary()}


def declared(hint, name: str = "value") -> pa.Field | None:
    """The field annotation `hint` declares, as `_field` infers it; None for tensors, `Any`, unions."""
    args = [a for a in typing.get_args(hint) if a is not type(None)]
    if typing.get_origin(hint) in (typing.Union, types.UnionType):
        return declared(args[0], name) if len(args) == 1 else None
    if hint in _SCALARS:
        return pa.field(name, _SCALARS[hint])
    if isinstance(hint, type) and issubclass(hint, pathlib.PurePath):
        return pa.field(name, BLOB, metadata={TAG: b"blob"})
    if typing.get_origin(hint) is list and args:
        item = declared(args[0], "item")
        return item and pa.field(name, pa.list_(item))
    if typing.get_origin(hint) in (dict, Mapping):  # a map, its unknown parts left to the values
        key, value = (declared(a, n) for a, n in zip(args or (None, None), ("key", "value"), strict=True))
        item = value or pa.field("value", pa.null())
        return pa.field(name, pa.map_(key.type if key else pa.string(), item))
    if dataclasses.is_dataclass(hint):
        hints = typing.get_type_hints(hint)
        children = [declared(hints[f.name], f.name) for f in dataclasses.fields(hint)]
        if any(c is None for c in children):
            return None
        return pa.field(name, pa.struct(children), metadata={TAG: type_tag(hint).encode()})
    return None


def _fill(inferred: pa.Field, declared: pa.Field | None) -> pa.Field:
    """`inferred`, with the parts its values left null-typed taken from `declared`."""
    t, d = inferred.type, declared and declared.type
    if d is None:
        return inferred
    if pa.types.is_null(t):
        return declared.with_name(inferred.name)
    if pa.types.is_struct(t) and pa.types.is_struct(d):
        t = pa.struct([_fill(f, d.field(f.name) if d.get_field_index(f.name) >= 0 else None) for f in t])
    elif pa.types.is_list(t) and pa.types.is_list(d):
        t = pa.list_(_fill(t.value_field, d.value_field))
    elif pa.types.is_map(t) and pa.types.is_map(d):
        t = pa.map_(t.key_type, _fill(t.item_field, d.item_field))
    return inferred.with_type(t)


def columns(rows: list) -> dict[str, list]:
    """Records (mappings, or objects whose attributes are the fields) as named columns."""
    dicts = [r if type(r) is dict or isinstance(r, Mapping) else vars(r) for r in rows]
    names = dict.fromkeys(_flat(dicts))
    return {n: list(map(operator.methodcaller("get", n), dicts)) for n in names}


def _flat(lists) -> list:
    return list(itertools.chain.from_iterable(lists))


def encode_rows(rows: list, blobs: dict | None = None) -> pa.RecordBatch:
    return encode(columns(rows), blobs)


def _category(v):
    if isinstance(v, pathlib.PurePath):
        return "path"
    if isinstance(v, list | tuple):
        return "list"
    if _tensor(v):
        return ("tensor", _dtype(v))
    if isinstance(v, pa.Scalar):
        return v.type
    return dict if isinstance(v, dict) else type(v)


_NUMBER_KINDS = ((bool, np.bool_), "bool"), ((int, np.integer), "int"), ((float, np.floating), "float")
_NUMBER_TYPES = {frozenset(k.split()): t for k, t in [("bool", pa.bool_()), ("int", pa.int64())]}
_NUMBER_TYPES |= {frozenset(k.split()): pa.float64() for k in ("float", "int float")}


def _number_kind(v) -> str | None:
    return next((kind for types_, kind in _NUMBER_KINDS if isinstance(v, types_)), None)


def _numbers(values: list) -> pa.DataType | None:
    """The type of mixed Python/numpy numbers (numpy as its Python kind, int widens to float), or None."""
    return _NUMBER_TYPES.get(frozenset(map(_number_kind, values)))


def _tensor_field(name: str, dtype: np.dtype, torch: bool, vector: bool) -> pa.Field:
    storage = tensor.storage(dtype, vector)
    return pa.field(name, storage, metadata={TAG: b"tensor:torch" if torch else b"tensor:numpy"})


def _field(name: str, values: list, path: str, hint: pa.DataType | None = None) -> pa.Field:
    """The Arrow field of `values` (one kind or None); `path` names it in errors; a `hint` map maps dicts."""
    present = [v for v in values if v is not None]
    if not present:
        return pa.field(name, pa.null())
    first, kinds = present[0], set(map(type, present))
    if len(kinds) == 1 and issubclass(type(first), _LEAVES):  # one leaf type: no per-value checks
        return pa.field(name, pa.array([first]).type)
    if len(kinds) == 1 and _tensor(first) and len({v.dtype for v in present}) == 1:  # one tensor dtype
        return _tensor_field(name, _dtype(first), _torch(first), all(v.ndim == 1 for v in present))
    if len(kinds) > 1 and (number := _numbers(present)) is not None:
        return pa.field(name, number)
    kind = _category(first)
    odd = next((v for v in present if _category(v) != kind), None)
    if odd is not None:
        odd, first_type = type(odd).__qualname__, type(first).__qualname__
        raise TypeError(f"cannot encode {odd} in {path}: {first_type} came first")
    if kind == "path":
        return pa.field(name, BLOB, metadata={TAG: b"blob"})
    if kind == "list":
        try:
            item = hint.value_type if _is(hint, pa.types.is_list) else None
            return pa.field(name, pa.list_(_field("item", _flat(present), f"{path}[]", item)))
        except TypeError:  # items of several kinds: positional fields, as a List template (K10)
            if len({len(v) for v in present}) != 1:
                raise
            items = [
                _field(str(i), list(map(operator.itemgetter(i), present)), f"{path}[{i}]")
                for i in range(len(first))
            ]
            tagged = [f.with_metadata({**(f.metadata or {}), b"fg.template": b"list"}) for f in items]
            return pa.field(name, pa.struct(tagged))
    if kind is dict:
        keys, mapped = _field("key", _flat(present), f"{path}.key"), _is(hint, pa.types.is_map)
        if not mapped and (pa.types.is_string(keys.type) or pa.types.is_null(keys.type)):  # a record
            sub = {f.name: f.type for f in hint} if _is(hint, pa.types.is_struct) else {}
            names = dict.fromkeys(_flat(present))
            fields = [_field(k, _child(present, _get(k)), f"{path}.{k}", sub.get(k)) for k in names]
            return pa.field(name, pa.struct(fields))
        value = hint.item_type if mapped else None
        items = _field("value", _flat(map(operator.methodcaller("values"), present)), f"{path}[]", value)
        key = pa.string() if pa.types.is_null(keys.type) else keys.type  # only empty dicts: no key seen
        return pa.field(name, pa.map_(key, items))
    if isinstance(kind, tuple):
        return _tensor_field(name, kind[1], _torch(first), all(v.ndim == 1 for v in present))
    if isinstance(kind, pa.DataType):
        return pa.field(name, kind)
    if dataclasses.is_dataclass(first):
        cls = type(first)
        hints, children = _hints(cls), []
        for f in dataclasses.fields(cls):
            values = list(map(operator.attrgetter(f.name), present))
            children.append(_field(f.name, values, f"{path}.{f.name}", hints.get(f.name)))
        return pa.field(name, pa.struct(children), metadata={TAG: type_tag(cls).encode()})
    if isinstance(first, _LEAVES):
        return pa.field(name, pa.array([first]).type)
    raise TypeError(f"cannot encode {type(first).__qualname__} in {path}")


def _offsets(lengths: list[int]) -> pa.Array:
    return pa.array(np.concatenate([[0], np.cumsum(lengths, dtype=np.int64)]).astype(np.int32))


def _mask(values: list) -> pa.Array | None:
    return pa.array([v is None for v in values]) if any(v is None for v in values) else None


def _build(values: list, field: pa.Field, blobs: dict | None) -> pa.Array:
    t, tag = field.type, _tag(field)
    if t == pa.binary() and not tag and values and all(type(v) is bytes for v in values):
        ends = np.cumsum([0, *map(len, values)])
        if ends[-1] < 2**31:  # one copy of the bytes into fresh memory, not one per cell
            bufs = [None, pa.py_buffer(ends.astype(np.int32)), pa.py_buffer(b"".join(values))]
            return pa.Array.from_buffers(t, len(values), bufs)
    if not (tag or pa.types.is_nested(t)):
        return pa.array(values, t)
    present, mask = [v for v in values if v is not None], _mask(values)
    if tag.startswith("tensor"):
        return tensor.build(values, present, t, mask)
    if tag == "blob":
        return pa.array([None if v is None else blob.cell(v, blobs) for v in values], BLOB)
    if pa.types.is_struct(t):
        if _template(t):
            getters = [operator.itemgetter(int(f.name)) for f in t]
        elif isinstance(next(iter(present), None), Mapping):  # a dict typed as a record
            getters = [_get(f.name) for f in t]
        else:
            getters = [operator.attrgetter(f.name) for f in t]
        children = [_build(_child(values, get), f, blobs) for get, f in zip(getters, t, strict=True)]
        if not children:  # only empty dicts
            return pa.array([None if v is None else {} for v in values], t)
        return pa.StructArray.from_arrays(children, fields=list(t), mask=mask)
    if pa.types.is_map(t):
        keys, at = _build(_flat(present), t.key_field, blobs), _offsets([len(v or ()) for v in values])
        items = _build(_flat(map(operator.methodcaller("values"), present)), t.item_field, blobs)
        return pa.MapArray.from_arrays(at, keys, items, type=t, mask=mask)
    if pa.types.is_list(t):
        child, at = _build(_flat(present), t.value_field, blobs), _offsets([len(v or ()) for v in values])
        return pa.ListArray.from_arrays(at, child, type=t, mask=mask)
    return pa.array(values, t)  # e.g. pyarrow scalars of another nested type


@functools.cache
def _hints(cls: type) -> dict[str, pa.DataType | None]:
    """The types a dataclass's field annotations declare (`declared`), by name."""
    try:
        hints = typing.get_type_hints(cls)
    except Exception:  # noqa: BLE001 (an unresolvable annotation declares nothing)
        return {}
    return {name: getattr(declared(hint, name), "type", None) for name, hint in hints.items()}


def _is(t: pa.DataType | None, test: Callable) -> bool:
    return t is not None and test(t)


def _get(key: str) -> Callable:
    return operator.methodcaller("get", key)


def _child(values: list, get: Callable) -> list:
    """`get(v)` of each value, null where the value is."""
    return [None if v is None else get(v) for v in values]


def decode(
    batch: pa.RecordBatch,
    blob: Callable[[str, bytes | None, str | None], pathlib.Path] | None = None,
    device: Callable[[int], object] | None = None,
) -> list[dict]:
    """The rows of `batch`; `blob(hash, at, name)` gives a blob's path, `device(id)` a device tensor."""
    columns = decode_columns(batch, blob, device)
    return [dict(zip(columns, row, strict=True)) for row in zip(*columns.values(), strict=True)]


def decode_columns(batch: pa.RecordBatch, blob=None, device=None) -> dict[str, list]:
    """The columns of `batch` as lists of values, as `decode` gives them."""
    return {f.name: _decode(batch.column(i), f, blob, device) for i, f in enumerate(batch.schema)}


def _values(arr: pa.Array) -> pa.Array:
    """The child values of a (possibly sliced) list or map array."""
    start, end = arr.offsets[0].as_py(), arr.offsets[-1].as_py()
    return arr.values.slice(start, end - start)


def _split(values: list, arr: pa.Array) -> list:
    """`values` cut into `arr`'s lists."""
    cuts = arr.offsets.to_numpy() - arr.offsets[0].as_py()
    return [None if n else values[cuts[i] : cuts[i + 1]] for i, n in enumerate(arr.is_null().to_pylist())]


def _template(t: pa.StructType) -> bool:
    """A struct holding a list's items by position (K10): the node's List argument, or mixed items."""
    return next(((f.metadata or {}).get(b"fg.template") for f in t), None) == b"list"


def _plain(field: pa.Field) -> bool:
    """A field Arrow's `to_pylist` decodes as the codec does: untagged, and no struct or map inside."""
    t = field.type
    return not _tag(field) and (not pa.types.is_nested(t) or pa.types.is_list(t) and _plain(t.value_field))


def _decode(arr: pa.Array, field: pa.Field, blob, device=None) -> list:
    t, tag = arr.type, _tag(field)
    if _plain(field):
        return arr.to_pylist()  # Arrow's own conversion: no per-value Python
    if (field.metadata or {}).get(DEVICE) == b"1":
        return [None if i is None else device(i) for i in arr.to_pylist()]
    if tag.startswith("tensor"):
        return tensor.decode(arr, tag == "tensor:torch")
    if tag == "blob":
        return [None if b is None else blob(b["hash"], b["at"], b["name"]) for b in arr.to_pylist()]
    if pa.types.is_struct(t):
        cols = arr.flatten()
        if (
            arr.null_count == 0
            and _template(t)
            and cols
            and len({f.type for f in t}) == 1
            and pa.types.is_primitive(t[0].type)
            and all(c.null_count == 0 and not _tag(f) for c, f in zip(cols, t, strict=True))
        ):
            return np.column_stack([c.to_numpy() for c in cols]).tolist()
        nulls = arr.is_null().to_pylist()
        children = [_decode(c, f, blob) for c, f in zip(cols, t, strict=True)]
        make = _record(tag) if tag.startswith("record:") else dict
        # A List/Map argument (K10): the node marks each field of its struct column.
        rows = zip(*children, strict=True) if children else itertools.repeat(())
        if _template(t):
            return [None if n else list(row) for n, row in zip(nulls, rows)]
        return [None if n else make(**dict(zip(t.names, row))) for n, row in zip(nulls, rows)]
    if pa.types.is_map(t):
        keys, items = _values(arr).flatten()
        pairs = list(zip(_decode(keys, t.key_field, blob), _decode(items, t.item_field, blob), strict=True))
        return [None if p is None else dict(p) for p in _split(pairs, arr)]
    if pa.types.is_list(t):
        return _split(_decode(_values(arr), t.value_field, blob), arr)
    return arr.to_pylist()


@functools.cache
def _record(tag: str) -> type:
    _, module, qualname = tag.split(":")
    module = MAIN if module == "__main__" and MAIN in sys.modules else module  # a worker's script
    return functools.reduce(getattr, qualname.split("."), importlib.import_module(module))
