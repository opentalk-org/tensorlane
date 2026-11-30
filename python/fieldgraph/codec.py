"""Python values ↔ Arrow (CPU only; CUDA IPC arrives with MVP 5).

Plain Arrow types where Arrow has one: scalars by pyarrow's inference, list/tuple → list, dict →
map, dataclass → struct, a pyarrow scalar keeps its type. The field metadata key `fg` says what
Arrow alone cannot, so that values decode as they went in:
- `tensor:numpy` / `tensor:torch`: struct<data: list<T>, shape: list<int64>>, filled from the
  arrays' buffers (never pickled); decoded as read-only views of the batch;
- `blob`: a `Path`, stored as the BLAKE3 hex of its content (the native side uploads it);
- `record:<module>:<qualname>`: the dataclass a struct came from.

A column given as one ndarray (the uniform encoder) and as a list of values (the general encoder)
encode to equal arrays, whatever the memory layout of the arrays.
"""

import dataclasses
import datetime as dt
import decimal
import functools
import importlib
import pathlib
import sys
import warnings
from collections.abc import Callable, Mapping

import blake3
import numpy as np
import pyarrow as pa

TAG = b"fg"
_LEAVES = (bool, int, float, str, bytes, dt.date, dt.time, dt.timedelta, decimal.Decimal, np.generic)


def _torch(v) -> bool:
    return "torch" in sys.modules and isinstance(v, sys.modules["torch"].Tensor)


def _tensor(v) -> bool:
    return isinstance(v, np.ndarray) or _torch(v)


def _host(v) -> np.ndarray:
    """A C-contiguous host array: a view when it already is one, else one copy."""
    return np.ascontiguousarray(v.detach().cpu().numpy() if _torch(v) else v)


def _dtype(v) -> np.dtype:
    return np.dtype(str(v.dtype).removeprefix("torch.")) if _torch(v) else v.dtype


def _tag(field: pa.Field) -> str:
    return (field.metadata or {}).get(TAG, b"").decode()


def encode(columns: Mapping[str, list | np.ndarray], blobs: dict | None = None) -> pa.RecordBatch:
    """Encodes named columns; `blobs` collects `content hash → Path` for the blobs met."""
    fields, arrays = [], []
    for name, values in columns.items():
        if _tensor(values) and len(values.shape) > 1:  # uniform: rows of one stacked array
            rows = _host(values)
            field = _tensor_field(name, rows.dtype, _torch(values))
            arrays.append(_tensors(rows.reshape(-1), [rows[0].shape] * len(rows), field.type))
        elif isinstance(values, np.ndarray):
            arrays.append(pa.array(values))
            field = pa.field(name, arrays[-1].type)
        else:
            field = _field(name, list(values), name)
            arrays.append(_build(list(values), field, blobs))
        fields.append(field)
    return pa.RecordBatch.from_arrays(arrays, schema=pa.schema(fields))


def encode_rows(rows: list, blobs: dict | None = None) -> pa.RecordBatch:
    """Encodes records: mappings, or objects whose attributes are the fields."""
    dicts = [r if isinstance(r, Mapping) else vars(r) for r in rows]
    names = dict.fromkeys(k for d in dicts for k in d)
    return encode({n: [d.get(n) for d in dicts] for n in names}, blobs)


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


def _tensor_field(name: str, dtype: np.dtype, torch: bool) -> pa.Field:
    data = pa.list_(pa.from_numpy_dtype(dtype))
    storage = pa.struct([("data", data), ("shape", pa.list_(pa.int64()))])
    return pa.field(name, storage, metadata={TAG: b"tensor:torch" if torch else b"tensor:numpy"})


def _field(name: str, values: list, path: str) -> pa.Field:
    """The Arrow field of `values`, all of one kind or None; `path` names it in errors."""
    present = [v for v in values if v is not None]
    if not present:
        return pa.field(name, pa.null())
    first, kind = present[0], _category(present[0])
    odd = next((v for v in present if _category(v) != kind), None)
    if odd is not None:
        raise TypeError(
            f"cannot encode {type(odd).__qualname__} in {path}: {type(first).__qualname__} came first"
        )
    if kind == "path":
        return pa.field(name, pa.string(), metadata={TAG: b"blob"})
    if kind == "list":
        return pa.field(name, pa.list_(_field("item", [x for v in present for x in v], f"{path}[]")))
    if kind is dict:
        keys = _field("key", [k for v in present for k in v], f"{path}.key")
        items = _field("value", [x for v in present for x in v.values()], f"{path}[]")
        return pa.field(name, pa.map_(keys.type, items))
    if isinstance(kind, tuple):
        return _tensor_field(name, kind[1], _torch(first))
    if isinstance(kind, pa.DataType):
        return pa.field(name, kind)
    if dataclasses.is_dataclass(first):
        cls = type(first)
        children = [
            _field(f.name, [getattr(v, f.name) for v in present], f"{path}.{f.name}")
            for f in dataclasses.fields(cls)
        ]
        return pa.field(
            name, pa.struct(children), metadata={TAG: f"record:{cls.__module__}:{cls.__qualname__}".encode()}
        )
    if isinstance(first, _LEAVES):
        return pa.field(name, pa.array([first]).type)
    raise TypeError(f"cannot encode {type(first).__qualname__} in {path}")


def _offsets(lengths: list[int]) -> pa.Array:
    return pa.array(np.concatenate([[0], np.cumsum(lengths, dtype=np.int64)]).astype(np.int32))


def _mask(values: list) -> pa.Array | None:
    return pa.array([v is None for v in values]) if any(v is None for v in values) else None


def _tensors(flat: np.ndarray, shapes: list[tuple | None], t: pa.DataType, mask=None) -> pa.Array:
    """A tensor column from its values in row order and each row's shape (None: a null row)."""
    sizes = [0 if s is None else int(np.prod(s)) for s in shapes]
    dims = pa.array([d for s in shapes if s is not None for d in s], pa.int64())
    data = pa.ListArray.from_arrays(_offsets(sizes), pa.array(flat))
    shape = pa.ListArray.from_arrays(_offsets([len(s or ()) for s in shapes]), dims)
    return pa.StructArray.from_arrays([data, shape], fields=list(t), mask=mask)


def _build(values: list, field: pa.Field, blobs: dict | None) -> pa.Array:
    t, tag, present = field.type, _tag(field), [v for v in values if v is not None]
    mask = _mask(values)
    if tag.startswith("tensor"):
        arrays = [_host(v) for v in present]
        it = iter(arrays)
        shapes = [None if v is None else next(it).shape for v in values]
        empty = np.empty(0, t.field("data").type.value_type.to_pandas_dtype())
        return _tensors(np.concatenate([a.reshape(-1) for a in arrays]) if arrays else empty, shapes, t, mask)
    if tag == "blob":
        return pa.array([None if v is None else _blob(pathlib.Path(v), blobs) for v in values], pa.string())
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
    return pa.array([v.as_py() if isinstance(v, pa.Scalar) else v for v in values], t)


def _blob(path: pathlib.Path, blobs: dict | None) -> str:
    digest = blake3.blake3(path.read_bytes()).hexdigest()
    if blobs is not None:
        blobs[digest] = path
    return digest


def decode(batch: pa.RecordBatch, blob: Callable[[str], pathlib.Path] | None = None) -> list[dict]:
    """The rows of `batch`; `blob` turns a blob hash into a local path."""
    columns = {f.name: _decode(batch.column(i), f, blob) for i, f in enumerate(batch.schema)}
    return [dict(zip(columns, row, strict=True)) for row in zip(*columns.values(), strict=True)]


def _values(arr: pa.Array) -> pa.Array:
    """The child values of a (possibly sliced) list or map array."""
    start, end = arr.offsets[0].as_py(), arr.offsets[-1].as_py()
    return arr.values.slice(start, end - start)


def _split(values: list, arr: pa.Array) -> list:
    """`values` cut into `arr`'s lists."""
    cuts = arr.offsets.to_numpy() - arr.offsets[0].as_py()
    return [None if n else values[cuts[i] : cuts[i + 1]] for i, n in enumerate(arr.is_null().to_pylist())]


def _decode(arr: pa.Array, field: pa.Field, blob) -> list:
    t, tag = arr.type, _tag(field)
    nulls = arr.is_null().to_pylist()
    if tag.startswith("tensor"):
        data, shape = arr.flatten()
        flat = data.flatten().to_numpy(zero_copy_only=False)
        dims = _split(shape.flatten().to_pylist(), shape)
        cuts = data.offsets.to_numpy() - data.offsets[0].as_py()
        out = [None if n else flat[cuts[i] : cuts[i + 1]].reshape(dims[i]) for i, n in enumerate(nulls)]
        if tag == "tensor:torch":
            import torch

            with warnings.catch_warnings():  # read-only views of the batch
                warnings.simplefilter("ignore", UserWarning)
                out = [x if x is None else torch.from_numpy(x) for x in out]
        return out
    if tag == "blob":
        return [None if h is None else blob(h) for h in arr.to_pylist()]
    if pa.types.is_struct(t):
        children = [_decode(c, f, blob) for c, f in zip(arr.flatten(), t, strict=True)]
        make = _record(tag) if tag.startswith("record:") else dict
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


@functools.cache
def _record(tag: str) -> type:
    _, module, qualname = tag.split(":")
    return functools.reduce(getattr, qualname.split("."), importlib.import_module(module))
