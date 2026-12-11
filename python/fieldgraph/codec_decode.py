"""Arrow → Python decoding and flat-struct shredding helpers for `fieldgraph.codec`."""

import functools
import importlib
import itertools
import json
import math
import sys
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
from pyarrow import types as pt

from fieldgraph import tensor
from fieldgraph.blob import MAIN

TAG, DEVICE = b"fg", b"fg.device"


def _tag(field: pa.Field) -> str:
    return (field.metadata or {}).get(TAG, b"").decode()


def _template(t: pa.StructType) -> bool:
    return next(((f.metadata or {}).get(b"fg.template") for f in t), None) == b"list"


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
    if pt.is_dictionary(arr.type):
        if pt.is_string_view(arr.type.value_type):
            return arr.dictionary.cast(pa.string()).take(arr.indices).cast(pa.string_view())
        return arr.dictionary_decode()
    return arr.values.slice(arr.offsets[0].as_py(), arr.offsets[-1].as_py() - arr.offsets[0].as_py())


def _split(values: list, arr: pa.Array) -> list:
    cuts = arr.offsets.to_numpy() - arr.offsets[0].as_py()
    return [None if n else values[cuts[i] : cuts[i + 1]] for i, n in enumerate(arr.is_null().to_pylist())]


def _plain(field: pa.Field) -> bool:
    t = field.type.value_type if pt.is_dictionary(field.type) else field.type
    ok = pt.is_string_view(t) or not pt.is_nested(t) or (pt.is_list(t) and _plain(t.value_field))
    return not _tag(field) and ok


def _is_bytes_blob(t: pa.DataType) -> bool:
    if not pt.is_struct(t) or len(t) != 4:
        return False
    return (
        t[0].name == "hash"
        and pt.is_string(t[0].type)
        and t[1].name == "name"
        and pt.is_string(t[1].type)
        and t[2].name == "inline"
        and (pt.is_binary(t[2].type) or pt.is_large_binary(t[2].type))
        and t[3].name == "at"
        and pt.is_fixed_size_binary(t[3].type)
        and t[3].type.byte_width == 16
    )


def _decode(arr: pa.Array, field: pa.Field, blob, device=None) -> list:
    t, tag = arr.type, _tag(field)
    if _plain(field):
        return arr.to_pylist()
    if pt.is_dictionary(t):
        return _decode(_values(arr), field.with_type(t.value_type), blob, device)
    if (field.metadata or {}).get(DEVICE) == b"1":
        return [None if i is None else device(i) for i in arr.to_pylist()]
    if tag.startswith("tensor"):
        return tensor.decode(arr, tag == "tensor:torch")
    if tag == "blob":
        return [None if b is None else blob(b["hash"], b["at"], b["name"]) for b in arr.to_pylist()]
    if tag == "bytes_blob" or _is_bytes_blob(t):
        out = []
        for b in arr.to_pylist():
            if b is None:
                out.append(None)
            elif b["inline"] is not None:
                out.append(b["inline"])
            else:
                if blob is None:
                    raise RuntimeError("cannot decode offloaded bytes_blob without blob fetcher")
                out.append(blob(b["hash"], b["at"], b["name"]).read_bytes())
        return out
    if pt.is_struct(t):
        cols, t0 = arr.flatten(), t[0].type if len(t) else None
        same = not arr.null_count and _template(t) and t0 is not None and pt.is_primitive(t0)
        if same and all(f.type == t0 and not c.null_count and not _tag(f) for c, f in zip(cols, t)):
            return np.column_stack([c.to_numpy() for c in cols]).tolist()
        nulls, kids = arr.is_null().to_pylist(), [_decode(c, f, blob) for c, f in zip(cols, t, strict=True)]
        make = _record(tag) if tag.startswith("record:") else dict
        rows = zip(*kids, strict=True) if kids else itertools.repeat(())
        build = list if _template(t) else lambda r: make(**dict(zip(t.names, r)))
        return [None if n else build(row) for n, row in zip(nulls, rows)]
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


def shred_flat_structs(batch: pa.RecordBatch) -> pa.RecordBatch:
    fs, arrs = [], []
    for f, col in zip(batch.schema, batch.columns, strict=True):
        t = f.type
        ok = pt.is_struct(t) and len(t) and not (_tag(f) or DEVICE in (f.metadata or {}) or _template(t))
        if ok and not any(pt.is_struct(sf.type) or "." in sf.name for sf in t):
            fs.extend(sf.with_name(f"{f.name}.{sf.name}") for sf in t), arrs.extend(col.flatten())
        else:
            fs.append(f), arrs.append(col)
    return pa.RecordBatch.from_arrays(arrs, schema=pa.schema(fs, batch.schema.metadata))


def unshred_flat_structs(batch: pa.RecordBatch) -> pa.RecordBatch:
    groups: dict[tuple[bool, str], list] = {}
    for f, col in zip(batch.schema, batch.columns, strict=True):
        root, dot, sub = f.name.partition(".")
        groups.setdefault((bool(dot), root), []).append((f.with_name(sub) if dot else f, col))
    fs, arrs = [], []
    for (is_s, name), items in groups.items():
        if not is_s:
            fs.append(items[0][0]), arrs.append(items[0][1])
            continue
        subs, cols = zip(*items, strict=True)
        mask = (
            pa.array(np.all([c.is_null().to_numpy(False) for c in cols], axis=0))
            if batch.num_rows and any(c.null_count for c in cols)
            else None
        )
        arr = pa.StructArray.from_arrays(list(cols), fields=list(subs), mask=mask)
        fs.append(pa.field(name, arr.type)), arrs.append(arr)
    return pa.RecordBatch.from_arrays(arrs, schema=pa.schema(fs, batch.schema.metadata))


def sql_params(params: Any) -> Any:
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
