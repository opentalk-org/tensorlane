"""Tensors: Arrow layout (`list<T>`/`fixed_size_list<T>[N]` for 1-D, `struct<data, shape>` else), CUDA IPC."""

import ctypes
import functools
import itertools
import math
import sys
import uuid
import warnings

import numpy as np
import pyarrow as pa

_IPC_LAZY_PEER = 1
_ids = itertools.count(1)
_held: dict[int, object] = {}


def storage(dtype: np.dtype, vector: bool, size: int | None = None) -> pa.DataType:
    data = pa.list_(pa.from_numpy_dtype(dtype), size if vector and size is not None else -1)
    return data if vector else pa.struct([("data", data), ("shape", pa.list_(pa.int64()))])


def _offsets(sizes: list[int]) -> pa.Array:
    return pa.array(np.concatenate([[0], np.cumsum(sizes, dtype=np.int64)]).astype(np.int32))


def column(flat: np.ndarray, shapes: list[tuple | None], t: pa.DataType, mask=None) -> pa.Array:
    if pa.types.is_fixed_size_list(t):
        if mask is not None:
            out = np.zeros((len(shapes), t.list_size), flat.dtype)
            out[[i for i, s in enumerate(shapes) if s is not None]] = flat.reshape(-1, t.list_size)
            flat = out.reshape(-1)
        return pa.FixedSizeListArray.from_arrays(pa.array(flat, t.value_type), type=t, mask=mask)
    sizes = _offsets([0 if s is None else math.prod(s) for s in shapes])
    if pa.types.is_list(t):
        return pa.ListArray.from_arrays(sizes, pa.array(flat), type=t, mask=mask)
    data = pa.ListArray.from_arrays(sizes, pa.array(flat))
    dims = pa.array(list(itertools.chain.from_iterable(s for s in shapes if s is not None)), pa.int64())
    shape = pa.ListArray.from_arrays(_offsets([len(s or ()) for s in shapes]), dims)
    return pa.StructArray.from_arrays([data, shape], fields=list(t), mask=mask)


def build(values: list, present: list, t: pa.DataType, mask) -> pa.Array:
    if mask is None and present and len({v.shape for v in present}) == 1:
        return stacked(host(stack(present)), t)
    arrays = [host(v) for v in present]
    it = iter(arrays)
    shapes = [None if v is None else next(it).shape for v in values]
    data = t if pa.types.is_list(t) or pa.types.is_fixed_size_list(t) else t.field("data").type
    empty = np.empty(0, data.value_type.to_pandas_dtype())
    return column(np.concatenate([a.reshape(-1) for a in arrays]) if arrays else empty, shapes, t, mask)


def decode(arr: pa.Array, torch: bool) -> list:
    out = views(arr)
    if torch:
        import torch as th

        with warnings.catch_warnings():
            warnings.simplefilter("ignore", UserWarning)
            out = [x if x is None else th.from_numpy(x) for x in out]
    return out


def stacked(rows: np.ndarray, t: pa.DataType) -> pa.Array:
    if pa.types.is_fixed_size_list(t):
        return pa.FixedSizeListArray.from_arrays(pa.array(rows.reshape(-1), t.value_type), type=t)
    n, shape = len(rows), rows.shape[1:]
    sizes = pa.array(np.arange(n + 1, dtype=np.int32) * math.prod(shape))
    vec = pa.types.is_list(t)
    data = pa.ListArray.from_arrays(sizes, pa.array(rows.reshape(-1)), type=t if vec else None)
    if vec:
        return data
    dims = pa.array(np.tile(np.asarray(shape, np.int64), n))
    shape_col = pa.ListArray.from_arrays(pa.array(np.arange(n + 1, dtype=np.int32) * len(shape)), dims)
    return pa.StructArray.from_arrays([data, shape_col], fields=list(t))


def views(arr: pa.Array) -> list:
    if pa.types.is_fixed_size_list(arr.type):
        size = arr.type.list_size
        flat = arr.values.slice(arr.offset * size, len(arr) * size).to_numpy(zero_copy_only=False)
        grid = flat.reshape(len(arr), size)
        if not arr.null_count:
            return list(grid)
        return [None if n else grid[i] for i, n in enumerate(arr.is_null().to_pylist())]
    vector = pa.types.is_list(arr.type)
    data, shape = (arr, None) if vector else arr.flatten()
    flat = data.flatten().to_numpy(zero_copy_only=False)
    cuts = data.offsets.to_numpy() - data.offsets[0].as_py()
    if arr.null_count == 0 and (row := _uniform(cuts, shape)):
        return list(flat.reshape(len(arr), *row))
    dims = [-1] * len(arr) if vector else shape.to_pylist()
    nulls = arr.is_null().to_pylist()
    return [None if n else flat[cuts[i] : cuts[i + 1]].reshape(dims[i]) for i, n in enumerate(nulls)]


def _uniform(cuts: np.ndarray, shape: pa.Array | None) -> tuple | None:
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
    return np.ascontiguousarray(v.detach().cpu().numpy() if is_torch(v) else v)


def stack(values: list):
    return sys.modules["torch"].stack(values) if is_torch(values[0]) else np.stack(values)


def dtype(v) -> np.dtype:
    return np.dtype(str(v.dtype).removeprefix("torch.")) if is_torch(v) else v.dtype


class _Handle(ctypes.Structure):
    _fields_ = [("reserved", ctypes.c_char * 64)]


@functools.cache
def _driver():
    return ctypes.CDLL("libcuda.so.1")


def _call(name: str, *args) -> None:
    if (code := getattr(_driver(), name)(*args)) != 0:
        raise RuntimeError(f"CUDA driver {name} failed with error {code}")


def _uuid(ordinal: int) -> bytes:
    dev, out = ctypes.c_int(), ctypes.create_string_buffer(16)
    _call("cuDeviceGet", ctypes.byref(dev), ordinal)
    _call("cuDeviceGetUuid", out, dev)
    return out.raw


def export(t) -> dict:
    import torch

    torch.cuda.current_stream(t.device).synchronize()
    ptr, base, size, handle = t.data_ptr(), ctypes.c_uint64(), ctypes.c_size_t(), _Handle()
    _call("cuMemGetAddressRange_v2", ctypes.byref(base), ctypes.byref(size), ctypes.c_uint64(ptr))
    _call("cuIpcGetMemHandle", ctypes.byref(handle), base)
    _held[ref_id := next(_ids)] = t
    dt = str(t.dtype).removeprefix("torch.")
    r = {"id": ref_id, "device": list(_uuid(t.device.index)), "handle": list(handle.reserved)}
    r |= {"offset": ptr - base.value, "len": t.numel() * t.element_size(), "dtype": dt}
    return r | {"shape": list(t.shape), "strides": list(t.stride())}


def release(ref_id: int) -> None:
    _held.pop(ref_id, None)


class _Device:
    def __init__(self, ref: dict, ptr: int):
        self.base, kind, shape = ptr, np.dtype(ref["dtype"]), tuple(ref["shape"])
        data, strides = (ptr + ref["offset"], True), tuple(s * kind.itemsize for s in ref["strides"])
        cai = {"shape": shape, "typestr": kind.str, "version": 3, "data": data, "strides": strides}
        self.__cuda_array_interface__ = cai


def open_ref(ref: dict):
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
    cuda = getattr(sys.modules.get("torch"), "cuda", None)
    if cuda is None or not cuda.is_initialized():
        return lambda: 0.0
    start, end = cuda.Event(enable_timing=True), cuda.Event(enable_timing=True)
    start.record()
    return lambda: (end.record(), end.synchronize(), start.elapsed_time(end) / 1000)[2]


def mem_stats() -> dict[str, int]:
    """Low-overhead per-call peak RAM and CUDA VRAM snapshot in bytes."""
    from contextlib import suppress

    out: dict[str, int] = {}
    with suppress(ImportError, OSError):
        import resource

        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        if rss > 0:
            out["peak_ram_bytes"] = rss * (1 if sys.platform == "darwin" else 1024)
    cuda = getattr(sys.modules.get("torch"), "cuda", None)
    if cuda is not None:
        with suppress(RuntimeError, AttributeError):
            if cuda.is_initialized():
                out["peak_vram_bytes"] = int(cuda.max_memory_allocated())
    return out
