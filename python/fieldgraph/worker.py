"""The Python worker: `python -m fieldgraph.worker`.

It speaks the language-neutral Link messages of crates/fg-model `wire.rs`; the native Link carries
them. A message is a u32 LE length, JSON meta (serde_json's form), zero padding to a multiple of
64 bytes, then the Arrow IPC stream of its batch, if it has one.

One stream per call: `Call` (the arguments as its batch), then for stream parameters `Batch` rows
up to `Mark::End`. The reply is `Batch` messages of a `value` column (≤1,024 rows each) and
`Mark::End`, or one `Error` with type name, message and traceback text. Each call is seeded from
its seed: `random`, the legacy `numpy.random` global (seed mod 2³²) and `torch`, each only once
imported; a module imported later is seeded at import. Calls write capture marks
(`\\x1ffg <call key> start|end`) to fds 1 and 2 so the node can attribute captured output.
"""

import asyncio
import functools
import importlib
import importlib.abc
import inspect
import json
import os
import random
import sys
import traceback

import pyarrow as pa

from fieldgraph import codec
from fieldgraph.bind import Op, op

ALIGN, CHUNK = 64, 1024
_END = {"Mark": "End"}
_instances: dict[str, object] = {}
_current = [0]


def encode(meta, batch: pa.RecordBatch | None = None) -> bytes:
    text = json.dumps(meta, separators=(",", ":"), ensure_ascii=False).encode()
    head = len(text).to_bytes(4, "little") + text
    head += bytes(-len(head) % ALIGN)
    if batch is None:
        return head
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, batch.schema) as w:
        w.write_batch(batch)
    return head + sink.getvalue().to_pybytes()


def decode(buf: bytes) -> tuple:
    """The meta and the batch (None without one); the batch is a view of `buf`."""
    n = int.from_bytes(buf[:4], "little")
    start = -(-(4 + n) // ALIGN) * ALIGN
    if start >= len(buf):
        return json.loads(buf[4 : 4 + n]), None
    return json.loads(buf[4 : 4 + n]), pa.ipc.open_stream(pa.py_buffer(buf)[start:]).read_next_batch()


def _seed(name: str) -> None:
    if name == "numpy":
        sys.modules["numpy"].random.seed(_current[0] % 2**32)
    elif name == "torch":
        sys.modules["torch"].manual_seed(_current[0])


class _SeedAtImport(importlib.abc.MetaPathFinder):
    def find_spec(self, name, path, target=None):
        if name not in ("numpy", "torch"):
            return None
        finders = (f for f in sys.meta_path if f is not self and hasattr(f, "find_spec"))
        spec = next((s for f in finders if (s := f.find_spec(name, path, target)) is not None), None)
        if spec is not None:
            run = spec.loader.exec_module

            def exec_module(module):
                run(module)
                _seed(name)

            spec.loader.exec_module = exec_module
        return spec


_HOOK = _SeedAtImport()


def seed_all(seed: int) -> None:
    _current[0] = seed
    random.seed(seed)
    for name in ("numpy", "torch"):
        if name in sys.modules:
            _seed(name)
    if _HOOK not in sys.meta_path:
        sys.meta_path.insert(0, _HOOK)


def _error(e: BaseException) -> dict:
    t = type(e)
    type_name = t.__qualname__ if t.__module__ == "builtins" else f"{t.__module__}.{t.__qualname__}"
    try:
        message = str(e)
    except Exception:  # noqa: BLE001 (any user __str__)
        message = f"<{type_name}: str() failed; args {e.args!r}>"
    return {
        "Error": {
            "type_name": type_name,
            "message": message,
            "traceback": "".join(traceback.format_exception(e)),
        }
    }


def remote_error(type_name: str, message: str, traceback: str) -> BaseException:
    """The exception a worker raised, rebuilt from its message when its type takes one, else a
    RuntimeError with the recorded text."""
    module, _, qualname = type_name.rpartition(".")
    try:
        err = functools.reduce(getattr, qualname.split("."), importlib.import_module(module or "builtins"))(
            message
        )
    except Exception:  # noqa: BLE001 (the type may not take a message)
        err = None
    return err if isinstance(err, BaseException) else RuntimeError(f"{type_name}: {message}\n{traceback}")


def _load(entry: str, op_key: str) -> tuple[Op, object]:
    """The op of an entry `module:qualname`, and its function or class instance (one per process)."""
    module, qualname = entry.split(":")
    found = functools.reduce(getattr, qualname.split("."), importlib.import_module(module))
    o = found if isinstance(found, Op) else op(found)
    if o.is_class and op_key not in _instances:
        _instances[op_key] = o.fn(**(o.init or {}))
    return o, _instances[op_key] if o.is_class else o.fn


def _stream(recv):
    """The rows of `Batch` messages up to `Mark::End`: values of a `value` column, else dicts."""
    while (msg := decode(recv()))[0] != _END:
        rows = codec.decode(msg[1])
        yield from ([r["value"] for r in rows] if msg[1].schema.names == ["value"] else rows)


async def _invoke(fn, kwargs: dict) -> list:
    out = fn(**kwargs)
    if inspect.isawaitable(out):
        out = await out
    if inspect.isasyncgen(out):
        return [x async for x in out]
    return list(out) if inspect.isgenerator(out) else [out]


def _mark(call_key: str, event: str) -> None:
    sys.stdout.flush(), sys.stderr.flush()
    for fd in (1, 2):
        os.write(fd, f"\x1ffg {call_key} {event}\n".encode())


async def serve_stream(recv, send) -> None:
    """Serves one call stream: `recv()` returns the next message, `send(bytes)` replies."""
    meta, args = decode(recv())
    call = meta["Call"]
    _mark(call["call_key"], "start")
    try:
        o, fn = _load(call["entry"], call["op_key"])
        seed_all(call["seed"])
        rows = codec.decode(args) or [{}]
        streams = {s: _stream(recv) for s in o.streams}
        if o.batch is not None:  # one call over lists, seeded from the first row
            results = (await _invoke(fn, {k: [r[k] for r in rows] for k in rows[0]}))[0]
        else:
            results = [v for r in rows for v in await _invoke(fn, {**r, **streams})]
        for i in range(0, max(len(results), 1), CHUNK):
            send(encode("Batch", codec.encode({"value": results[i : i + CHUNK]})))
        send(encode(_END))
    except Exception as e:  # noqa: BLE001 (user errors cross as Error messages)
        send(encode(_error(e)))
    finally:
        _mark(call["call_key"], "end")


async def serve(accept) -> None:
    """Serves call streams until `accept()` returns None; async calls run concurrently."""
    loop, tasks = asyncio.get_running_loop(), set()
    while (stream := await loop.run_in_executor(None, accept)) is not None:
        task = asyncio.create_task(serve_stream(*stream))
        tasks.add(task)
        task.add_done_callback(tasks.discard)
    await asyncio.gather(*tasks)


def detach_stdin() -> None:
    fd = os.open(os.devnull, os.O_RDONLY)
    os.dup2(fd, 0)
    os.close(fd)


def main() -> None:
    from fieldgraph import _native

    detach_stdin()
    asyncio.run(serve(_native.worker_link().accept))


if __name__ == "__main__":
    main()
