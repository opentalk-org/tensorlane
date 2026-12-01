"""Tensors: their Arrow layout, host views of NumPy arrays and torch tensors, CUDA IPC device refs,
and GPU time.

A column whose rows are all 1-D is a vector column, `list<T>`, which SQL reads as plain lists; any
other tensor column is `struct<data: list<T>, shape: list<int64>>`. Both are filled from the
arrays' buffers and read back as read-only views of the batch.

A CUDA tensor crosses to a reader on the same machine as a `DeviceRef` (contracts.md §2.7): device
UUID, raw CUDA IPC handle of its allocation, offset, length, dtype, shape and element strides. It
is a neutral record (the CUDA driver API through ctypes), not torch's private sharing tuple. The
producer keeps each exported tensor until `release(id)`; the reader closes the mapping when done.
"""

import ctypes
import itertools
import math
import sys
import uuid
import warnings

import numpy as np
import pyarrow as pa

_IPC_LAZY_PEER = 1
_ids = itertools.count(1)
_held: dict[int, object] = {}  # exported tensors, alive until the reader releases them


def storage(dtype: np.dtype, vector: bool) -> pa.DataType:
    data = pa.list_(pa.from_numpy_dtype(dtype))
    return data if vector else pa.struct([("data", data), ("shape", pa.list_(pa.int64()))])


def _offsets(sizes: list[int]) -> pa.Array:
    return pa.array(np.concatenate([[0], np.cumsum(sizes, dtype=np.int64)]).astype(np.int32))


def column(flat: np.ndarray, shapes: list[tuple | None], t: pa.DataType, mask=None) -> pa.Array:
    """A tensor column from its values in row order and each row's shape (None: a null row)."""
    sizes = _offsets([0 if s is None else math.prod(s) for s in shapes])
    if pa.types.is_list(t):
        return pa.ListArray.from_arrays(sizes, pa.array(flat), type=t, mask=mask)
    data = pa.ListArray.from_arrays(sizes, pa.array(flat))
    dims = pa.array(list(itertools.chain.from_iterable(s for s in shapes if s is not None)), pa.int64())
    shape = pa.ListArray.from_arrays(_offsets([len(s or ()) for s in shapes]), dims)
    return pa.StructArray.from_arrays([data, shape], fields=list(t), mask=mask)


def build(values: list, present: list, t: pa.DataType, mask) -> pa.Array:
    """A tensor column of `values` (`present`: those not None), as type `t`."""
    if mask is None and present and len({v.shape for v in present}) == 1:  # one copy, no per-row work
        return stacked(host(stack(present)), t)
    arrays = [host(v) for v in present]
    it = iter(arrays)
    shapes = [None if v is None else next(it).shape for v in values]
    data = t if pa.types.is_list(t) else t.field("data").type
    empty = np.empty(0, data.value_type.to_pandas_dtype())
    return column(np.concatenate([a.reshape(-1) for a in arrays]) if arrays else empty, shapes, t, mask)


def decode(arr: pa.Array, torch: bool) -> list:
    """Read-only numpy (or torch) views of a tensor column's rows."""
    out = views(arr)
    if torch:
        import torch as th

        with warnings.catch_warnings():  # read-only views of the batch
            warnings.simplefilter("ignore", UserWarning)
            out = [x if x is None else th.from_numpy(x) for x in out]
    return out


def stacked(rows: np.ndarray, t: pa.DataType) -> pa.Array:
    """A tensor column from one C-contiguous array whose first axis is the rows: offsets and shapes
    by arithmetic, the values one zero-copy view."""
    n, shape = len(rows), rows.shape[1:]
    sizes = pa.array(np.arange(n + 1, dtype=np.int32) * math.prod(shape))
    data = pa.ListArray.from_arrays(
        sizes, pa.array(rows.reshape(-1)), type=t if pa.types.is_list(t) else None
    )
    if pa.types.is_list(t):
        return data
    dims = pa.array(np.tile(np.asarray(shape, np.int64), n))
    shape_col = pa.ListArray.from_arrays(pa.array(np.arange(n + 1, dtype=np.int32) * len(shape)), dims)
    return pa.StructArray.from_arrays([data, shape_col], fields=list(t))


def views(arr: pa.Array) -> list:
    """Each row of a tensor column as a read-only NumPy view of the batch (None: a null row)."""
    vector = pa.types.is_list(arr.type)
    data, shape = (arr, None) if vector else arr.flatten()
    flat = data.flatten().to_numpy(zero_copy_only=False)
    cuts = data.offsets.to_numpy() - data.offsets[0].as_py()
    if arr.null_count == 0 and (row := _uniform(cuts, shape)):  # rank >= 1, one shape: one reshape
        return list(flat.reshape(len(arr), *row))
    dims = [-1] * len(arr) if vector else shape.to_pylist()
    return [
        None if n else flat[cuts[i] : cuts[i + 1]].reshape(dims[i])
        for i, n in enumerate(arr.is_null().to_pylist())
    ]


def _uniform(cuts: np.ndarray, shape: pa.Array | None) -> tuple | None:
    """The one shape of every row, or None when rows differ."""
    sizes = np.diff(cuts)
    if len(sizes) == 0 or (sizes != sizes[0]).any():
        return None
    if shape is None:
        return (int(sizes[0]),)
    rank = np.diff(shape.offsets.to_numpy())
    if (rank != rank[0]).any():
        return None
    dims = shape.flatten().to_numpy().reshape(len(rank), rank[0])
    return None if (dims != dims[0]).any() else tuple(int(d) for d in dims[0])


def is_torch(v) -> bool:
    return "torch" in sys.modules and isinstance(v, sys.modules["torch"].Tensor)


def is_tensor(v) -> bool:
    return isinstance(v, np.ndarray) or is_torch(v)


def is_cuda(v) -> bool:
    return is_torch(v) and v.is_cuda


def host(v) -> np.ndarray:
    """A C-contiguous host array: a view when it already is one, else one copy."""
    return np.ascontiguousarray(v.detach().cpu().numpy() if is_torch(v) else v)


def stack(values: list):
    """Arrays or tensors of one shape and dtype as one array, rows first (one copy)."""
    return sys.modules["torch"].stack(values) if is_torch(values[0]) else np.stack(values)


def dtype(v) -> np.dtype:
    return np.dtype(str(v.dtype).removeprefix("torch.")) if is_torch(v) else v.dtype


class _Handle(ctypes.Structure):
    _fields_ = [("reserved", ctypes.c_char * 64)]


_cuda: list = []


def _driver():
    if not _cuda:
        _cuda.append(ctypes.CDLL("libcuda.so.1"))
    return _cuda[0]


def _call(name: str, *args) -> None:
    if (code := getattr(_driver(), name)(*args)) != 0:
        raise RuntimeError(f"CUDA driver {name} failed with error {code}")


def _uuid(ordinal: int) -> bytes:
    dev, out = ctypes.c_int(), ctypes.create_string_buffer(16)
    _call("cuDeviceGet", ctypes.byref(dev), ordinal)
    _call("cuDeviceGetUuid", out, dev)
    return out.raw


def export(t) -> dict:
    """A `DeviceRef` of a CUDA tensor, after its stream is synced; `t` stays alive until released."""
    import torch

    torch.cuda.current_stream(t.device).synchronize()
    ptr, base, size, handle = t.data_ptr(), ctypes.c_uint64(), ctypes.c_size_t(), _Handle()
    _call("cuMemGetAddressRange_v2", ctypes.byref(base), ctypes.byref(size), ctypes.c_uint64(ptr))
    _call("cuIpcGetMemHandle", ctypes.byref(handle), base)
    ref_id = next(_ids)
    _held[ref_id] = t
    return {
        "id": ref_id,
        "device": list(_uuid(t.device.index)),
        "handle": list(handle.reserved),
        "offset": ptr - base.value,
        "len": t.numel() * t.element_size(),
        "dtype": str(t.dtype).removeprefix("torch."),
        "shape": list(t.shape),
        "strides": list(t.stride()),
    }


def release(ref_id: int) -> None:
    _held.pop(ref_id, None)


class _Device:
    """An opened device ref, readable by torch through `__cuda_array_interface__`."""

    def __init__(self, ref: dict, ptr: int):
        item = np.dtype(ref["dtype"]).itemsize
        self.base, self.__cuda_array_interface__ = (
            ptr,
            {
                "shape": tuple(ref["shape"]),
                "typestr": np.dtype(ref["dtype"]).str,
                "version": 3,
                "data": (ptr + ref["offset"], True),
                "strides": tuple(s * item for s in ref["strides"]),
            },
        )


def open_ref(ref: dict):
    """The tensor a `DeviceRef` names, on the local device with its UUID (read-only by contract)."""
    import torch

    want = bytes(ref["device"])
    ordinal = next((i for i in range(torch.cuda.device_count()) if _uuid(i) == want), None)
    if ordinal is None:
        raise RuntimeError(f"device {uuid.UUID(bytes=want)} is not visible to this worker")
    handle, ptr = _Handle(bytes(ref["handle"])), ctypes.c_uint64()
    with torch.cuda.device(ordinal):
        _call("cuIpcOpenMemHandle_v2", ctypes.byref(ptr), handle, _IPC_LAZY_PEER)
    dev = _Device(ref, ptr.value)
    return torch.as_tensor(dev, device=f"cuda:{ordinal}"), dev


def close_ref(dev: _Device) -> None:
    _call("cuIpcCloseMemHandle", ctypes.c_uint64(dev.base))


def gpu_clock():
    """A stop function giving the GPU seconds since this call: CUDA event time when torch has
    initialised CUDA, else 0."""
    cuda = getattr(sys.modules.get("torch"), "cuda", None)
    if cuda is None or not cuda.is_initialized():
        return lambda: 0.0
    start, end = cuda.Event(enable_timing=True), cuda.Event(enable_timing=True)
    start.record()

    def stop() -> float:
        end.record()
        end.synchronize()
        return start.elapsed_time(end) / 1000

    return stop
