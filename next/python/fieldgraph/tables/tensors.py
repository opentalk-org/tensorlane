"""NumPy arrays, torch tensors and pyarrow arrays <-> Arrow columns, without pickling.

A tensor (an `ndarray`, a strided torch `Tensor`, on any device) is a struct
`{data: list<T>, shape: list<int64>, dtype: utf8}` marked `fg.tensor`: `data` holds the
C-order elements, so DuckDB, Polars and pylance read the numbers. `dtype` names the value's
own type (`float32`, `torch.bfloat16`), so a value comes back as the type it was and cell
keys tell a float32 array from a float64 one. A CUDA tensor is stored from host memory: the
device is placement and never part of a value (design rule 5). `bfloat16` has no NumPy
type; its elements are stored as their `uint16` bits.

A column whose rows are already one contiguous buffer (one row, or rows that are adjacent
views of one buffer, such as inputs a function passes on) is built over that buffer; other
columns are packed with one copy. Decoding gives read-only NumPy views of the column buffer.
Torch tensors decode as views only in a worker process (`PROCESS_WORKER`), whose input
buffers are read-only mappings, so an in-place write fails instead of reaching shared
memory; elsewhere they are copies.

Same-machine hand-off: a column built over memory another process can map (an input passed
on, a NumPy `memmap` of a shared-memory file, a torch tensor shared under the `file_system`
strategy) is named to the transport (`take_shared`), which sends a reference instead of the
bytes. Private memory is copied into the frame as before; values are identical either way.

pyarrow arrays are stored as Arrow lists (`fg.array`), NumPy scalars as their own Arrow type
(`fg.npscalar`).
"""

from __future__ import annotations

import contextlib
import mmap
import os
import pathlib
import pickle
import sys
import threading
from typing import Any

import numpy as np
import pyarrow as pa

from fieldgraph._native import HANDLES as HANDLES

_NATIVE_ORDER = ("=", "|", "<" if sys.byteorder == "little" else ">")
_INT32_MAX = 2**31 - 1


def _is_native(dtype: np.dtype) -> bool:
    return dtype.byteorder in _NATIVE_ORDER

TENSOR = b"fg.tensor"
ARRAY = b"fg.array"
NPSCALAR = b"fg.npscalar"

# Set by the worker process: its input buffers are read-only mappings (torch inputs can be
# views), and output columns built over shared memory are named to its transport.
PROCESS_WORKER = False

_pending = threading.local()

# HANDLES ("__fg_cuda_", from `_native`) prefixes the internal column next to a tensor
# column `<c>`: a CUDA IPC handle per row whose value lives on a GPU, for a reader process
# on the same machine.


class Devices:
    """GPU tensors. A tensor on a GPU is copied to the host through pinned staging buffers
    (cell keys and commits need its bytes), and also exported as a CUDA IPC handle: a
    reader process on the same machine with that GPU opens it in place instead of copying
    the host bytes back to the device. torch counts one release per export, so every
    handle is opened or discarded exactly once. Tests replace `DEVICES` with a fake."""

    def is_device(self, v: Any) -> bool:
        torch = _torch()
        return torch is not None and isinstance(v, torch.Tensor) and v.device.type == "cuda"

    def stored_dtype(self, v: Any) -> str | None:
        return _torch_dtype_name(v)

    def to_host(self, values: list[Any]) -> list[tuple[np.ndarray, str]]:
        """Host copies of one column's GPU values (one element type), back to back in one
        pinned buffer: the column is then built over it without another copy."""
        import torch

        sizes = [t.numel() * t.element_size() for t in values]
        flat = torch.empty(sum(sizes), dtype=torch.uint8, pin_memory=True)
        staged, at = [], 0
        for t, n in zip(values, sizes, strict=True):
            view = flat[at : at + n].view(t.dtype).view(t.shape)
            view.copy_(t.detach(), non_blocking=True)
            staged.append(view)
            at += n
        for dev in dict.fromkeys(t.device for t in values):
            torch.cuda.synchronize(dev)
        return [_host(b) for b in staged]

    def export(self, v: Any) -> bytes:
        from torch.multiprocessing.reductions import reduce_tensor

        _, args = reduce_tensor(v.detach())
        return pickle.dumps(args)

    def open(self, handle: bytes) -> Any:
        """The tensor in place, or None when this process cannot open it (no such GPU)."""
        import torch

        args = pickle.loads(handle)
        if not torch.cuda.is_available() or args[6] >= torch.cuda.device_count():
            return None
        from torch.multiprocessing.reductions import rebuild_cuda_tensor

        return rebuild_cuda_tensor(*args)

    def discard(self, handle: bytes) -> None:
        args = pickle.loads(handle)
        args[4]._release_ipc_counter(args[11], args[12], device=args[6])


DEVICES = Devices()


@contextlib.contextmanager
def exporting():
    """Within this, encoding a tensor column in a worker process exports its GPU values;
    `take_handles` returns them."""
    _pending.export = PROCESS_WORKER
    _pending.handles = None
    try:
        yield
    finally:
        _pending.export = False


def take_handles() -> list[bytes | None] | None:
    """The CUDA IPC handles of the last tensor column encoded under `exporting`, one per
    row, or None when it had no GPU values."""
    out = getattr(_pending, "handles", None)
    _pending.handles = None
    return out


def open_handles(values: list[Any], handles: pa.Array) -> None:
    """Swap in place every value whose GPU original this process can open; release the
    handles it cannot open (each handle is opened or discarded exactly once)."""
    for i, h in enumerate(handles.to_pylist()):
        if h is None:
            continue
        opened = DEVICES.open(h)
        if opened is None:
            DEVICES.discard(h)
        else:
            values[i] = opened


def discard_handles(handles: pa.Array) -> None:
    """Release handles no reader will open (the node sends them back to their producer)."""
    for h in handles.to_pylist():
        if h is not None:
            DEVICES.discard(h)


def take_shared() -> list[tuple[int, int, str, int]]:
    """Shared-memory files the columns this thread encoded since the last call are built
    over: `(address, length, file name, file offset)`, for the transport to name them in
    place (`WorkerLink.send(shared=...)`) instead of copying."""
    out = getattr(_pending, "shared", [])
    _pending.shared = []
    return out


def _shm_dir() -> pathlib.Path:
    return pathlib.Path(os.environ.get("FG_SHM_DIR", "/dev/shm"))


def _numpy_share(a: np.ndarray) -> tuple[int, int, str, int] | None:
    """The mapping a NumPy array's memory belongs to when it is a `memmap` of a file in
    the shared-memory dir (a check of the array's own attributes, no system calls)."""
    root: Any = a
    while root is not None and not isinstance(root, np.memmap):
        root = getattr(root, "base", None)
    m = getattr(root, "_mmap", None)
    filename = getattr(root, "filename", None)
    if not isinstance(m, mmap.mmap) or filename is None:
        return None
    path = pathlib.Path(filename)
    if path.parent != _shm_dir():
        return None
    start = np.frombuffer(m, dtype=np.uint8).__array_interface__["data"][0]
    file_offset = root.offset - root.offset % mmap.ALLOCATIONGRANULARITY
    return start, len(m), path.name, file_offset


def _torch_share(t: Any) -> tuple[int, int, str, int] | None:
    """The shared-memory file of a CPU tensor in shared memory under torch's `file_system`
    strategy (files under the default `file_descriptor` strategy are unlinked: they cannot
    be named, and the tensor is copied like private memory)."""
    import torch.multiprocessing as tmp

    if t.device.type != "cpu" or not t.is_shared() or tmp.get_sharing_strategy() != "file_system":
        return None
    storage = t.untyped_storage()
    _, handle, _ = storage._share_filename_cpu_()
    name = handle.decode().lstrip("/")
    if not (_shm_dir() / name).exists():
        return None
    # torch's file starts with a header (its reference count): the mapping, not the
    # storage, starts at file offset 0. The kernel's map of this process says where.
    return _mapping_of(storage.data_ptr(), _shm_dir() / name)


def _mapping_of(address: int, path: pathlib.Path) -> tuple[int, int, str, int] | None:
    """`(start, length, file name, file offset)` of the mapping of `path` holding `address`."""
    with open("/proc/self/maps") as f:
        for line in f:
            parts = line.split()
            if len(parts) < 6 or parts[5] != str(path):
                continue
            lo, hi = (int(x, 16) for x in parts[0].split("-"))
            if lo <= address < hi:
                return lo, hi - lo, path.name, int(parts[2], 16)
    return None


_NUMPY_ARROW = {
    "bool": pa.bool_(),
    "int8": pa.int8(),
    "int16": pa.int16(),
    "int32": pa.int32(),
    "int64": pa.int64(),
    "uint8": pa.uint8(),
    "uint16": pa.uint16(),
    "uint32": pa.uint32(),
    "uint64": pa.uint64(),
    "float16": pa.float16(),
    "float32": pa.float32(),
    "float64": pa.float64(),
}
_STORED = {**_NUMPY_ARROW, "bfloat16": pa.uint16()}


def _torch() -> Any:
    """The torch module if this process imported it; a value can only be a tensor then."""
    return sys.modules.get("torch")


def _torch_dtype_name(t: Any) -> str | None:
    name = str(t.dtype).removeprefix("torch.")
    return name if name in _STORED else None


def describe(v: Any) -> tuple[str, str] | None:
    """`(kind, detail)` of an array-like value, or None. kind is `tensor` (detail: the
    stored element type), `array` / `chunked` (detail: the Arrow type), or `npscalar`."""
    if DEVICES.is_device(v):
        name = DEVICES.stored_dtype(v)
        return ("tensor", name) if name else None
    if isinstance(v, np.ndarray):
        name = v.dtype.name
        return ("tensor", name) if name in _NUMPY_ARROW and not v.dtype.hasobject else None
    if isinstance(v, np.generic):
        name = v.dtype.name
        return ("npscalar", name) if name in _NUMPY_ARROW and name != "bool" else None
    torch = _torch()
    if torch is not None and isinstance(v, torch.Tensor):
        if v.layout != torch.strided or v.is_quantized:
            return None
        name = _torch_dtype_name(v)
        return ("tensor", "bfloat16" if name == "bfloat16" else name) if name else None
    if isinstance(v, pa.Array):
        return "array", _type_id(v.type)
    if isinstance(v, pa.ChunkedArray):
        return "chunked", _type_id(v.type)
    return None


def annotated_dtype(tp: Any) -> str | None:
    """The element type an `npt.NDArray[X]` or `np.ndarray[S, np.dtype[X]]` annotation fixes,
    if it is one a tensor column stores."""
    import typing

    import numpy.typing as npt

    origin, args = typing.get_origin(tp), typing.get_args(tp)
    if origin is npt.NDArray and len(args) == 1:
        scalar = args[0]
    elif origin is np.ndarray and len(args) == 2 and typing.get_args(args[1]):
        scalar = typing.get_args(args[1])[0]
    else:
        return None
    try:
        name = np.dtype(scalar).name
    except TypeError:
        return None
    return name if name in _NUMPY_ARROW else None


_types: dict[str, pa.DataType] = {}


def _type_id(t: pa.DataType) -> str:
    s = pa.schema([pa.field("t", t)]).serialize().to_pybytes().hex()
    _types.setdefault(s, t)
    return s


def arrow_type(kind: str, detail: str) -> tuple[pa.DataType, dict[bytes, bytes]]:
    """The column type and field metadata of one kind."""
    if kind == "tensor":
        t = pa.struct(
            [
                pa.field("data", pa.list_(pa.field("item", _STORED[detail]))),
                pa.field("shape", pa.list_(pa.field("item", pa.int64()))),
                pa.field("dtype", pa.string()),
            ]
        )
        return t, {TENSOR: b"1"}
    if kind in ("array", "chunked"):
        return pa.list_(pa.field("item", _types[detail])), {ARRAY: kind.encode()}
    if kind == "npscalar":
        return _NUMPY_ARROW[detail], {NPSCALAR: detail.encode()}
    raise ValueError(kind)


def _host(v: Any) -> tuple[np.ndarray, str]:
    """C-order host elements of a tensor value and its dtype name (`torch.` prefixed for
    torch values). A CUDA tensor is copied to the host here."""
    if DEVICES.is_device(v):
        return DEVICES.to_host([v])[0]
    if isinstance(v, np.ndarray):
        # (`np.ascontiguousarray` would turn a 0-d array into a 1-d one.)
        if not _is_native(v.dtype):
            v = v.astype(v.dtype.newbyteorder("="), order="C", copy=True)
        elif not v.flags.c_contiguous:
            v = v.copy(order="C")
        return v, v.dtype.name
    t = v.detach()
    if t.device.type != "cpu":
        t = t.to("cpu")
    name = _torch_dtype_name(t)
    if name == "bfloat16":
        import torch

        return t.contiguous().view(torch.int16).numpy().view(np.uint16), "torch.bfloat16"
    return t.contiguous().numpy(), f"torch.{name}"


def to_value(v: Any, kind: str) -> Any:
    """A value in the form `pa.array` builds a nested column from (the slow path, used for
    tensors inside structs and lists)."""
    if kind == "tensor":
        data, name = _host(v)
        return {"data": data.reshape(-1), "shape": list(data.shape), "dtype": name}
    if kind == "array":
        return v.to_pylist()
    if kind == "chunked":
        return v.combine_chunks().to_pylist()
    return v.item()


def _contiguous_run(arrays: list[np.ndarray]) -> int | None:
    """The address of the first array when the arrays lie back to back in memory, in
    order: the column can then be built over that memory without copying."""
    start = arrays[0].__array_interface__["data"][0]
    at = start
    for a in arrays:
        if a.__array_interface__["data"][0] != at:
            return None
        at += a.nbytes
    return start


def encode_tensors(values: list[Any], detail: str) -> pa.Array:
    """A tensor column (None rows are nulls)."""
    on_device = [i for i, v in enumerate(values) if v is not None and DEVICES.is_device(v)]
    staged = (
        dict(zip(on_device, DEVICES.to_host([values[i] for i in on_device]), strict=True))
        if on_device
        else {}
    )
    if on_device and getattr(_pending, "export", False):
        _pending.handles = [DEVICES.export(v) if i in staged else None for i, v in enumerate(values)]
    hosts: list[np.ndarray] = []
    names: list[str | None] = []
    originals: list[Any] = []
    for i, v in enumerate(values):
        if v is None:
            names.append(None)
            continue
        data, name = staged[i] if i in staged else _host(v)
        hosts.append(data)
        names.append(name)
        originals.append(v)
    elem = _STORED[detail]
    if not hosts:
        flat = pa.array([], elem)
    elif elem == pa.bool_():  # Arrow packs booleans into bits: always a copy
        flat = pa.array(np.concatenate([h.reshape(-1) for h in hosts]), elem)
    else:
        start = _contiguous_run(hosts)
        if start is not None:
            # The rows' own memory; the buffer keeps every row's array alive.
            buf = pa.foreign_buffer(start, sum(h.nbytes for h in hosts), base=hosts)
            first = originals[0]
            torch = _torch()
            if isinstance(first, np.ndarray):
                share = _numpy_share(hosts[0])
            elif torch is not None and isinstance(first, torch.Tensor):
                share = _torch_share(first)
            else:
                share = None
            if share is not None and PROCESS_WORKER:
                if not hasattr(_pending, "shared"):
                    _pending.shared = []
                _pending.shared.append(share)
        else:
            buf = pa.py_buffer(np.concatenate([h.reshape(-1) for h in hosts]))
        flat = pa.Array.from_buffers(elem, sum(h.size for h in hosts), [None, buf])
    offsets = np.zeros(len(values) + 1, dtype=np.int64)
    shape_offsets = np.zeros(len(values) + 1, dtype=np.int64)
    dims: list[int] = []
    it = iter(hosts)
    for i, n in enumerate(names):
        size, nd = 0, 0
        if n is not None:
            h = next(it)
            size, nd = h.size, h.ndim
            dims.extend(h.shape)
        offsets[i + 1] = offsets[i] + size
        shape_offsets[i + 1] = shape_offsets[i] + nd
    mask = pa.array([n is None for n in names])
    if int(offsets[-1]) > _INT32_MAX:
        data = pa.LargeListArray.from_arrays(pa.array(offsets, pa.int64()), flat)
        data_field = pa.field("data", pa.large_list(pa.field("item", elem)))
    else:
        data = pa.ListArray.from_arrays(pa.array(offsets.astype(np.int32), pa.int32()), flat)
        data_field = pa.field("data", pa.list_(pa.field("item", elem)))
    dims_arr = pa.array(dims, pa.int64())
    if int(shape_offsets[-1]) > _INT32_MAX:
        shape = pa.LargeListArray.from_arrays(pa.array(shape_offsets, pa.int64()), dims_arr)
        shape_field = pa.field("shape", pa.large_list(pa.field("item", pa.int64())))
    else:
        shape = pa.ListArray.from_arrays(pa.array(shape_offsets.astype(np.int32), pa.int32()), dims_arr)
        shape_field = pa.field("shape", pa.list_(pa.field("item", pa.int64())))
    fields = [data_field, shape_field, pa.field("dtype", pa.string())]
    return pa.StructArray.from_arrays(
        [data, shape, pa.array(names, pa.string())],
        fields=fields,
        mask=mask if any(mask.to_pylist()) else None,
    )


def encode_arrays(values: list[Any], kind: str, detail: str) -> pa.Array:
    t = _types[detail]
    parts = [(v.combine_chunks() if isinstance(v, pa.ChunkedArray) else v) for v in values if v is not None]
    flat = parts[0] if len(parts) == 1 else pa.concat_arrays(parts) if parts else pa.array([], t)
    offsets = [0]
    for v in values:
        offsets.append(offsets[-1] + (0 if v is None else len(v)))
    mask = pa.array([v is None for v in values])
    null_mask = mask if any(mask.to_pylist()) else None
    if offsets[-1] > _INT32_MAX:
        return pa.LargeListArray.from_arrays(pa.array(offsets, pa.int64()), flat, mask=null_mask)
    return pa.ListArray.from_arrays(pa.array(offsets, pa.int32()), flat, mask=null_mask)


def _rebuild_one(data: np.ndarray, shape: list[int], name: str) -> Any:
    out = data.reshape(shape)
    if not name.startswith("torch."):
        return out
    import torch

    if name == "torch.bfloat16":
        out = out.view(np.int16)
        return (torch.from_numpy(out) if PROCESS_WORKER else torch.from_numpy(out.copy())).view(
            torch.bfloat16
        )
    if PROCESS_WORKER:
        import warnings

        with warnings.catch_warnings():
            warnings.simplefilter("ignore", UserWarning)  # read-only input: writes must fail
            return torch.from_numpy(out)
    return torch.from_numpy(out.copy())


def decode_tensors(arr: pa.Array) -> list[Any]:
    """Values of a tensor column: views of its buffer (see the module docstring)."""
    arr = arr.storage if isinstance(arr, pa.ExtensionArray) else arr
    data = arr.field("data")
    shape = arr.field("shape")
    names = arr.field("dtype").to_pylist()
    valid = arr.is_valid().to_numpy(zero_copy_only=False) if arr.null_count else None
    values = data.values
    off = data.offsets.to_numpy()
    if values.type == pa.bool_():
        flat = values.to_numpy(zero_copy_only=False)
    else:
        flat = values.to_numpy(zero_copy_only=True)
        flat.flags.writeable = False
    dims = shape.values.to_numpy(zero_copy_only=False)
    soff = shape.offsets.to_numpy()
    out: list[Any] = []
    for i in range(len(arr)):
        if valid is not None and not valid[i]:
            out.append(None)
            continue
        name = names[i]
        piece = flat[off[i] : off[i + 1]]
        if name != "torch.bfloat16" and not name.startswith("torch."):
            piece = piece.view(np.dtype(name)) if piece.dtype.name != name else piece
        out.append(_rebuild_one(piece, [int(d) for d in dims[soff[i] : soff[i + 1]]], name))
    return out


def rebuild(v: dict[str, Any]) -> Any:
    """One tensor from its `to_pylist` form (tensors inside structs and lists)."""
    name = v["dtype"]
    np_name = "uint16" if name == "torch.bfloat16" else name.removeprefix("torch.")
    data = np.asarray(v["data"], dtype=np_name)
    return _rebuild_one(data, list(v["shape"]), name)


def decode_arrays(arr: pa.Array, kind: str) -> list[Any]:
    out: list[Any] = []
    for i in range(len(arr)):
        if not arr[i].is_valid:
            out.append(None)
            continue
        a = arr[i].values
        out.append(pa.chunked_array([a]) if kind == "chunked" else a)
    return out


def npscalar(dtype: str, x: Any) -> Any:
    return np.dtype(dtype).type(x)


def decode_npscalars(arr: pa.Array, dtype: str) -> list[Any]:
    t = np.dtype(dtype).type
    return [None if x is None else t(x) for x in arr.to_pylist()]


def canonical_bytes(v: Any) -> bytes | None:
    """The bytes a tensor or array argument is hashed by: its dtype, shape and C-order
    elements, independent of device and memory layout; None for other values."""
    d = describe(v)
    if d is None:
        return None
    kind, _ = d
    if kind == "tensor":
        data, name = _host(v)
        return b"tensor:" + name.encode() + b":" + repr(data.shape).encode() + b":" + data.tobytes()
    if kind in ("array", "chunked"):
        a = v.combine_chunks() if kind == "chunked" else v
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, pa.schema([pa.field("a", a.type)])) as w:
            w.write_batch(pa.record_batch([a], names=["a"]))
        return kind.encode() + b":" + sink.getvalue().to_pybytes()
    return b"npscalar:" + v.dtype.name.encode() + b":" + v.tobytes()
