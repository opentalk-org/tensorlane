"""Shared runtime helpers for stateful batched TTS adapters.

Keeps device/precision selection, per-row RNG isolation, OOM-safe CUDA cleanup,
autocast, and bounded reference-audio caching in one obvious place so individual
adapters stay short, inspectable, and free of copy-pasted boilerplate.
"""

from __future__ import annotations

import contextlib
import hashlib
from collections import OrderedDict
from collections.abc import Callable, Iterator
from typing import Literal

Precision = Literal["bf16", "fp16", "int8", "fp32"]


def resolve_device_dtype(precision: Precision):
    """Return `(device, torch_dtype)` for the requested explicit `precision`."""
    import torch

    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    if device.type != "cuda":
        return device, torch.float32
    bf16_ok = torch.cuda.get_device_capability(device)[0] >= 8
    bf16_dtype = torch.bfloat16 if bf16_ok else torch.float16
    dtype_map = {
        "bf16": bf16_dtype,
        "fp16": torch.float16,
        "int8": bf16_dtype,
        "fp32": torch.float32,
    }
    if precision not in dtype_map:
        raise ValueError(f"Unsupported precision {precision!r}")
    return device, dtype_map[precision]


def autocast_ctx(device, dtype):
    """Return `torch.autocast` on CUDA for reduced precisions, else `nullcontext`."""
    import torch

    if device.type == "cuda" and dtype != torch.float32:
        return torch.autocast(device_type="cuda", dtype=dtype)
    return contextlib.nullcontext()


@contextlib.contextmanager
def gpu_inference_guard(device) -> Iterator[None]:
    """Run under `torch.inference_mode()` and keep the caching allocator warm unless out of memory."""
    import torch

    try:
        with torch.inference_mode():
            yield
    except torch.cuda.OutOfMemoryError:
        torch.cuda.empty_cache()
        raise


@contextlib.contextmanager
def row_rng(seed: int, device) -> Iterator[None]:
    """Isolate CPU + CUDA RNG state for a single row so output is batch-size invariant."""
    import torch

    devices = [device.index or 0] if device is not None and device.type == "cuda" else []
    with torch.random.fork_rng(devices=devices, enabled=True):
        torch.manual_seed(seed)
        if device is not None and device.type == "cuda":
            torch.cuda.manual_seed(seed)
        yield


class RefCache[T]:
    """Bounded LRU cache keyed by content SHA-256 of reference audio bytes."""

    def __init__(self, max_entries: int = 64) -> None:
        if max_entries < 0:
            raise ValueError("negative cache capacity")
        self._max_entries = max_entries
        self._items: OrderedDict[str, T] = OrderedDict()

    def get_or_compute(self, ref_bytes: bytes, compute: Callable[[bytes], T], salt: str = "") -> T:
        return self.get_many([ref_bytes], lambda missing: [compute(missing[0])], salt)[0]

    def get_many(
        self,
        keys: list[bytes],
        compute: Callable[[list[bytes]], list[T]],
        salt: str = "",
    ) -> list[T]:
        """Run the encoder once on all unique misses. Keep hits alive across eviction."""
        ids = [hashlib.sha256(data).hexdigest() + ":" + salt for data in keys]
        values = {}
        missing = {}
        for key, data in zip(ids, keys, strict=True):
            if key in self._items:
                self._items.move_to_end(key)
                values[key] = self._items[key]
            else:
                missing[key] = data
        if missing:
            fresh = dict(zip(missing, compute(list(missing.values())), strict=True))
            values.update(fresh)
            self._items.update(fresh)
            while len(self._items) > self._max_entries:
                self._items.popitem(last=False)
        return [values[key] for key in ids]


class GenerationLimitError(RuntimeError):
    """The model did not emit a stop before exhausting its generation budget."""
