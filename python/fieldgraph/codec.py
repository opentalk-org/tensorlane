"""Python values ↔ Arrow.

Plain Arrow types where Arrow has one: scalars by pyarrow's inference, list/tuple → list, dict →
map, dataclass → struct, a pyarrow scalar keeps its type. The field metadata key `fg` says what
Arrow alone cannot, so that values decode as they went in:
- `tensor:numpy` / `tensor:torch`: list<T> for 1-D rows, else struct<data: list<T>, shape:
  list<int64>> (`tensor.storage`), never pickled; decoded as read-only views of the batch. With `devices`, a
  column of CUDA tensors is instead `uint64` device-ref ids (metadata `fg.device` = 1);
- `blob`: a `Path`, as struct<hash: utf8, at: fixed_size_binary(16)> (O-D3): the BLAKE3 hex of
  its content and its pack location, filled by whoever packs it (null until then);
- `record:<module>:<qualname>`: the dataclass a struct came from.

A column given as one ndarray (the uniform encoder) and as a list of values (the general encoder)
encode to equal arrays, whatever the memory layout of the arrays.

`value_keys` hashes argument values into cell keys by the rule of crates/fg-logic `keys.rs`.
"""

import dataclasses
import datetime as dt
import decimal
import functools
import importlib
import pathlib
import types
import typing
import warnings
from collections.abc import Callable, Mapping

import blake3
import numpy as np
import pyarrow as pa

from fieldgraph import tensor
from fieldgraph.blob import MAIN, Blob
from fieldgraph.walker import CELL, derive

TAG, DEVICE = b"fg", b"fg.device"
BLOB = pa.struct([("hash", pa.string()), ("at", pa.binary(16))])
_LEAVES = (bool, int, float, str, bytes, dt.date, dt.time, dt.timedelta, decimal.Decimal, np.generic)
_torch, _tensor, _host, _dtype = tensor.is_torch, tensor.is_tensor, tensor.host, tensor.dtype


def _tag(field: pa.Field) -> str:
    return (field.metadata or {}).get(TAG, b"").decode()


def ipc(batch: pa.RecordBatch) -> bytes:
    """The Arrow IPC stream of one batch."""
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


def encode(columns: Mapping[str, list | np.ndarray], blobs: dict | None = None,
           devices: list | None = None, declared: Mapping[str, pa.Field | None] = {}) -> pa.RecordBatch:  # fmt: skip
    """Encodes named columns; `blobs` collects `content hash → Path` of new blobs, `devices` CUDA
    tensors' `DeviceRef`s (None: copied to the host); `declared` types what values leave null."""
    fields, arrays = [], []
    for name, values in columns.items():
        cuda = devices is not None and not _tensor(values) and len(values) > 0
        if cuda and all(v is None or tensor.is_cuda(v) for v in values):
            refs = [None if v is None else tensor.export(v) for v in values]
            devices.extend(r for r in refs if r is not None)
            arrays.append(pa.array([r and r["id"] for r in refs], pa.uint64()))
            field = pa.field(name, pa.uint64(), metadata={TAG: b"tensor:torch", DEVICE: b"1"})
        elif _tensor(values) and len(values.shape) > 1:  # uniform: rows of one stacked array
            rows = _host(values)
            field = _tensor_field(name, rows.dtype, _torch(values), rows.ndim == 2)
            arrays.append(tensor.column(rows.reshape(-1), [rows[0].shape] * len(rows), field.type))
        elif isinstance(values, np.ndarray):
            arrays.append(pa.array(values))
            field = pa.field(name, arrays[-1].type)
        else:
            field = _fill(_field(name, list(values), name), declared.get(name))
            arrays.append(_build(list(values), field, blobs))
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
    if dataclasses.is_dataclass(hint):
        hints = typing.get_type_hints(hint)
        children = [declared(hints[f.name], f.name) for f in dataclasses.fields(hint)]
        record = not any(c is None for c in children)
        return pa.field(name, pa.struct(children), metadata={TAG: _record_tag(hint)}) if record else None
    return None


def _record_tag(cls: type) -> bytes:
    return f"record:{cls.__module__}:{cls.__qualname__}".encode()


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
    return inferred.with_type(t)


def columns(rows: list) -> dict[str, list]:
    """Records (mappings, or objects whose attributes are the fields) as named columns."""
    dicts = [r if type(r) is dict or isinstance(r, Mapping) else vars(r) for r in rows]
    names = dict.fromkeys(k for d in dicts for k in d)
    return {n: [d.get(n) for d in dicts] for n in names}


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


def _tensor_field(name: str, dtype: np.dtype, torch: bool, vector: bool) -> pa.Field:
    storage = tensor.storage(dtype, vector)
    return pa.field(name, storage, metadata={TAG: b"tensor:torch" if torch else b"tensor:numpy"})


def _field(name: str, values: list, path: str) -> pa.Field:
    """The Arrow field of `values`, all of one kind or None; `path` names it in errors."""
    present = [v for v in values if v is not None]
    if not present:
        return pa.field(name, pa.null())
    first, kinds = present[0], set(map(type, present))
    if len(kinds) == 1 and issubclass(type(first), _LEAVES):  # one leaf type: no per-value checks
        return pa.field(name, pa.array([first]).type)
    kind = _category(first)
    odd = next((v for v in present if _category(v) != kind), None)
    if odd is not None:
        raise TypeError(
            f"cannot encode {type(odd).__qualname__} in {path}: {type(first).__qualname__} came first"
        )
    if kind == "path":
        return pa.field(name, BLOB, metadata={TAG: b"blob"})
    if kind == "list":
        return pa.field(name, pa.list_(_field("item", [x for v in present for x in v], f"{path}[]")))
    if kind is dict:
        keys = _field("key", [k for v in present for k in v], f"{path}.key")
        items = _field("value", [x for v in present for x in v.values()], f"{path}[]")
        key = pa.string() if pa.types.is_null(keys.type) else keys.type  # only empty dicts: no key seen
        return pa.field(name, pa.map_(key, items))
    if isinstance(kind, tuple):
        return _tensor_field(name, kind[1], _torch(first), all(v.ndim == 1 for v in present))
    if isinstance(kind, pa.DataType):
        return pa.field(name, kind)
    if dataclasses.is_dataclass(first):
        cls = type(first)
        fields = dataclasses.fields(cls)
        children = [_field(f.name, [getattr(v, f.name) for v in present], f"{path}.{f.name}") for f in fields]
        return pa.field(name, pa.struct(children), metadata={TAG: _record_tag(cls)})
    if isinstance(first, _LEAVES):
        return pa.field(name, pa.array([first]).type)
    raise TypeError(f"cannot encode {type(first).__qualname__} in {path}")


def _offsets(lengths: list[int]) -> pa.Array:
    return pa.array(np.concatenate([[0], np.cumsum(lengths, dtype=np.int64)]).astype(np.int32))


def _mask(values: list) -> pa.Array | None:
    return pa.array([v is None for v in values]) if any(v is None for v in values) else None


def _build(values: list, field: pa.Field, blobs: dict | None) -> pa.Array:
    t, tag = field.type, _tag(field)
    if not (tag or pa.types.is_nested(t)):
        return pa.array(values, t)
    present, mask = [v for v in values if v is not None], _mask(values)
    if tag.startswith("tensor"):
        arrays = [_host(v) for v in present]
        it = iter(arrays)
        shapes = [None if v is None else next(it).shape for v in values]
        data = t if pa.types.is_list(t) else t.field("data").type
        empty = np.empty(0, data.value_type.to_pandas_dtype())
        return tensor.column(
            np.concatenate([a.reshape(-1) for a in arrays]) if arrays else empty, shapes, t, mask
        )
    if tag == "blob":
        return pa.array([None if v is None else _blob(v, blobs) for v in values], BLOB)
    if pa.types.is_struct(t):
        children = [_build([None if v is None else getattr(v, f.name) for v in values], f, blobs) for f in t]
        return pa.StructArray.from_arrays(children, fields=list(t), mask=mask)
    if pa.types.is_map(t):
        keys = _build([k for v in present for k in v], t.key_field, blobs)
        items = _build([x for v in present for x in v.values()], t.item_field, blobs)
        return pa.MapArray.from_arrays(
            _offsets([len(v or ()) for v in values]), keys, items, type=t, mask=mask
        )
    if pa.types.is_list(t):
        child = _build([x for v in present for x in v], t.value_field, blobs)
        return pa.ListArray.from_arrays(_offsets([len(v or ()) for v in values]), child, type=t, mask=mask)
    return pa.array(values, t)  # e.g. pyarrow scalars of another nested type


def _blob(path, blobs: dict | None) -> dict:
    """A blob cell; a blob read in untouched keeps its hash and location without being read."""
    if isinstance(path, Blob):
        return {"hash": path.hash, "at": path.pack}
    digest = blake3.blake3(max_threads=blake3.blake3.AUTO).update_mmap(path)  # 3.7x a chunked read
    if blobs is not None:
        blobs[digest.hexdigest()] = pathlib.Path(path)
    return {"hash": digest.hexdigest(), "at": None}


def decode(batch: pa.RecordBatch, blob: Callable[[str, bytes | None], pathlib.Path] | None = None,
           device: Callable[[int], object] | None = None) -> list[dict]:  # fmt: skip
    """The rows of `batch`; `blob(hash, at)` gives a blob's local path and `device(id)` the
    tensor of a device ref."""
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


def _decode(arr: pa.Array, field: pa.Field, blob, device=None) -> list:
    t, tag = arr.type, _tag(field)
    nulls = arr.is_null().to_pylist()
    if (field.metadata or {}).get(DEVICE) == b"1":
        return [None if i is None else device(i) for i in arr.to_pylist()]
    if tag.startswith("tensor"):
        out = tensor.views(arr)
        if tag == "tensor:torch":
            import torch

            with warnings.catch_warnings():  # read-only views of the batch
                warnings.simplefilter("ignore", UserWarning)
                out = [x if x is None else torch.from_numpy(x) for x in out]
        return out
    if tag == "blob":
        return [None if b is None else blob(b["hash"], b["at"]) for b in arr.to_pylist()]
    if pa.types.is_struct(t):
        children = [_decode(c, f, blob) for c, f in zip(arr.flatten(), t, strict=True)]
        make = _record(tag) if tag.startswith("record:") else dict
        # A List/Map argument (K10): the node marks each field of its struct column.
        template = next(((f.metadata or {}).get(b"fg.template") for f in t), None)
        if template == b"list":
            return [None if n else [c[i] for c in children] for i, n in enumerate(nulls)]
        return [
            None if n else make(**{f.name: c[i] for f, c in zip(t, children)}) for i, n in enumerate(nulls)
        ]
    if pa.types.is_map(t):
        keys, items = _values(arr).flatten()
        pairs = list(zip(_decode(keys, t.key_field, blob), _decode(items, t.item_field, blob), strict=True))
        return [None if p is None else dict(p) for p in _split(pairs, arr)]
    if pa.types.is_list(t):
        return _split(_decode(_values(arr), t.value_field, blob), arr)
    return arr.to_pylist()


_UNITS = {"s": "s", "ms": "m", "us": "u", "ns": "n"}
_TAGS = {  # Arrow C data interface formats of the leaf types
    pa.null(): "n", pa.bool_(): "b", pa.int8(): "c", pa.uint8(): "C", pa.int16(): "s", pa.uint16(): "S",
    pa.int32(): "i", pa.uint32(): "I", pa.int64(): "l", pa.uint64(): "L", pa.float16(): "e",
    pa.float32(): "f", pa.float64(): "g", pa.date32(): "tdD", pa.date64(): "tdm",
    pa.month_day_nano_interval(): "tin",
}  # fmt: skip
_LISTS = (pa.types.is_list, pa.types.is_large_list, pa.types.is_list_view, pa.types.is_large_list_view)


def _value_tag(t: pa.DataType) -> str:
    T = pa.types
    if T.is_dictionary(t):
        return _value_tag(t.value_type)
    if t in _TAGS:
        return _TAGS[t]
    if T.is_string(t) or T.is_large_string(t) or T.is_string_view(t):
        return "u"
    if T.is_binary(t) or T.is_large_binary(t) or T.is_binary_view(t):
        return "z"
    if T.is_fixed_size_binary(t) and not T.is_decimal(t):
        return f"w:{t.byte_width}"
    if T.is_time(t) or T.is_timestamp(t) or T.is_duration(t):
        kind = "tt" if T.is_time(t) else "tD" if T.is_duration(t) else "ts"
        return kind + _UNITS[t.unit] + (f":{t.tz or ''}" if T.is_timestamp(t) else "")
    if T.is_decimal(t):
        width = {128: "", 32: ",32", 64: ",64", 256: ",256"}[t.bit_width]
        return f"d:{t.precision},{t.scale}{width}"
    if any(f(t) for f in _LISTS) or T.is_fixed_size_list(t):
        return f"+l({_value_tag(t.value_type)})"
    if T.is_struct(t):
        return "+s(" + ",".join(f"{len(f.name.encode())}:{f.name}{_value_tag(f.type)}" for f in t) + ")"
    if T.is_map(t):
        return f"+m({_value_tag(t.key_type)},{_value_tag(t.item_type)})"
    raise TypeError(f"arguments of type {t} cannot be keyed")


def value_keys(arr: pa.Array | pa.ChunkedArray) -> list[bytes]:
    """The hash of each value: equal values get equal keys whatever the chunking, offsets, view
    layout or dictionary encoding."""
    if isinstance(arr, pa.ChunkedArray):
        return [k for c in arr.chunks for k in value_keys(c)]
    t = arr.type
    if pa.types.is_dictionary(t):
        return value_keys(arr.dictionary_decode())
    if t == BLOB:  # a blob keys by its hash; where it is packed stays out
        return value_keys(pa.StructArray.from_arrays([arr.flatten()[0]], ["hash"], mask=arr.is_null()))
    tag, n, T = _value_tag(t).encode(), len(arr), pa.types
    if T.is_null(t):
        rows = [None] * n
    elif T.is_boolean(t):
        rows = [None if v is None else bytes([v]) for v in arr.to_pylist()]
    elif T.is_string(t) or T.is_large_string(t) or T.is_string_view(t):
        rows = [None if v is None else v.encode() for v in arr.to_pylist()]
    elif T.is_binary(t) or T.is_large_binary(t) or T.is_binary_view(t):
        rows = arr.to_pylist()
    elif any(f(t) for f in _LISTS) or T.is_fixed_size_list(t) or T.is_map(t):
        if T.is_fixed_size_list(t):
            size, at = t.list_size, arr.offset
            spans = [((at + r) * size, (at + r + 1) * size) for r in range(n)]
        else:
            starts = arr.offsets.to_pylist()
            sizes = arr.sizes.to_pylist() if hasattr(arr, "sizes") else None  # a list view
            spans = list(zip(starts, starts[1:] if sizes is None else map(sum, zip(starts, sizes))))
        if T.is_map(t):
            keys, items = value_keys(arr.keys), value_keys(arr.items)
            child = [k + v for k, v in zip(keys, items, strict=True)]
        else:
            child = value_keys(arr.values)
        rows = [b"".join(sorted(child[a:b]) if T.is_map(t) else child[a:b]) for a, b in spans]
    elif T.is_struct(t):
        fields = [value_keys(arr.field(i)) for i in range(t.num_fields)]
        rows = [b"".join(f[r] for f in fields) for r in range(n)]
    else:
        w = t.byte_width
        data = arr.buffers()[1].to_pybytes()[arr.offset * w : (arr.offset + n) * w]
        rows = [data[r * w : (r + 1) * w] for r in range(n)]
    valid = arr.is_valid().to_pylist()
    return [derive(CELL, b"value", tag, b"=", v) if ok else derive(CELL, b"value", tag, b"null") for v, ok in zip(rows, valid, strict=True)]  # fmt: skip


@functools.cache
def _record(tag: str) -> type:
    _, module, qualname = tag.split(":")
    return functools.reduce(getattr, qualname.split("."), importlib.import_module(module))
