"""Call execution helpers for `fieldgraph.worker`."""

import contextlib
import functools
import importlib
import inspect
import json
import os
import sys
import time
import traceback
import types
import typing

from fieldgraph import _native, blob
from fieldgraph.calls import Finished, Gives, LoadedOp, Yields, load_op
from fieldgraph.link import QUICK, SEEDS, SLOW, Inbox, Stream, seed_all, state_value

_instances: dict[str, object] = {}
_PLAIN = {type(None), bool, int, float, str, bytes, list, dict, tuple}


def _tensor():
    from fieldgraph import tensor

    return tensor


def _error(e: BaseException) -> dict:
    t = type(e)
    name = t.__qualname__ if t.__module__ == "builtins" else f"{t.__module__}.{t.__qualname__}"
    try:
        msg = str(e)
    except Exception:  # noqa: BLE001 (any user __str__)
        msg = f"<{name}: str() failed; args {e.args!r}>"
    return {"Error": {"type_name": name, "message": msg, "traceback": "".join(traceback.format_exception(e))}}


def remote_error(type_name: str, message: str, traceback: str) -> BaseException:
    """Rebuilds a worker exception from its message when its type takes one, else a RuntimeError."""
    mod, _, qual = type_name.rpartition(".")
    try:
        err = functools.reduce(getattr, qual.split("."), importlib.import_module(mod or "builtins"))(message)
    except Exception:  # noqa: BLE001 (the type may not take a message)
        err = None
    return err if isinstance(err, BaseException) else RuntimeError(f"{type_name}: {message}\n{traceback}")


def _resume_type(o: LoadedOp):
    if o.resume is None:
        return None
    fn = o.fn.__init__ if o.is_class else o.fn
    ann = inspect.signature(fn).parameters[o.resume].annotation
    if ann is inspect.Parameter.empty:
        return None
    if isinstance(ann, str):
        mod_name = getattr(o.fn, "__module__", None)
        mod = sys.modules.get(blob.MAIN if mod_name == "__main__" else mod_name) or sys.modules.get(mod_name)
        ns = {**vars(typing), **(vars(mod) if mod else {}), **(getattr(fn, "__globals__", None) or {})}
        hint = eval(ann, ns)
    else:
        hint = ann
    args = typing.get_args(hint) if typing.get_origin(hint) in (typing.Union, types.UnionType) else (hint,)
    return tuple(typing.get_origin(a) or a for a in args if a is not type(None))


async def _invoke(fn, kwargs: dict, emit):
    out = fn(**kwargs)
    return out if type(out) in _PLAIN else await _settle(out, emit)


async def _settle(out, emit):
    if inspect.isawaitable(out):
        out = await out
    if emit is None:
        return out
    if inspect.isasyncgen(out):
        async for x in out:
            emit(x)
        return None
    if inspect.isgenerator(out):
        if hasattr(emit, "put_gen"):
            return emit.put_gen(out)
        while True:
            try:
                emit(next(out))
            except StopIteration as stop:
                return stop.value
    return out


def _construct(o: LoadedOp, init: dict, seed: int, blob_ctx=None):
    seed_all(seed)
    if (state := init.pop("__fg_resume", None)) is not None:
        init[o.resume] = state_value(state, blob_ctx)
    for v in init.values():
        if isinstance(v, blob.Blob):
            os.fspath(v)
    return o.fn(**init)


def _pos_ok(fn, names: list[str]) -> bool:
    with contextlib.suppress(TypeError, ValueError):
        ps = list(inspect.signature(fn).parameters.values())
        kinds = (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        return len(names) <= len(ps) and all(p.name == nm and p.kind in kinds for p, nm in zip(ps, names))
    return False


async def _call(inbox: Inbox, call: dict, args) -> tuple | None:
    o = load_op(call["entry"])
    if o.is_class:
        k = call.get("instance") or call["op_key"]
        inst = _instances.get(k)
        if inst is None:
            inst = _instances[k] = _construct(o, dict(o.init or {}), call["seed"], inbox.blob())
        fn = getattr(inst, call["method"]) if call.get("method") else inst
    else:
        fn = o.fn
    resume = _resume_type(o)
    seed_all(call["seed"])
    inbox.streams = list(call.get("streams", o.streams))
    is_async = inspect.iscoroutinefunction(fn) or inspect.isasyncgenfunction(fn)
    named = args.schema if args is not None else ()
    once = {f.name for f in named if b"fg.constant" in (f.metadata or {})}
    non_const = {f.name for f in named} - {"__fg_seed", "__fg_rank"}
    plain = not (is_async or call.get("batch") or o.yields or inbox.streams) and args is not None
    if plain and args.schema.get_field_index("__fg_resume") == -1 and not (non_const <= once):
        finished, n, nb = Finished(inbox, o.returns), args.num_rows, args.nbytes
        step = max(64, (1 << 20) // max(1, nb // n)) if n > 128 and nb > (2 << 20) else max(1, n)
        for off in range(0, max(1, n), step):
            cols = inbox.columns(args if step >= n else args.slice(off, min(step, n - off)))
            seeds, _ = cols.pop("__fg_seed", None), cols.pop("__fg_rank", None)
            if _rows(inbox, fn, cols, seeds, finished, off):
                break
        return None
    columns = inbox.columns(args)
    states, seeds, _ = (columns.pop(k, None) for k in ("__fg_resume", "__fg_seed", "__fg_rank"))
    streams, finished = (
        {s: Stream(inbox, s, not o.yields) for s in inbox.streams},
        Finished(inbox, o.returns),
    )
    n = len(next(iter(columns.values()), [None]))
    if call.get("batch"):
        kwargs = {k: v[0] if k in once else v for k, v in columns.items() if v}
        if states:
            kwargs[o.resume] = [None if x is None else state_value(x, inbox.blob()) for x in states]
        finished.values = _batch_values(o, await _invoke(fn, kwargs, None), n)
    else:
        names = list(columns)
        values = zip(*columns.values(), strict=True) if columns else iter([()])
        rows = (dict(zip(names, row, strict=True)) for row in values)
        if states:
            rows = (
                {**r, o.resume: state_value(x, inbox.blob())} if x is not None else r
                for r, x in zip(rows, states)
            )
        finished.watch(n > 1 and not (o.yields or streams))
        inbox.kept = {} if n > 1 else None
        yields, gives = (
            Yields(inbox, resume, call["call_key"], o.has_ret, n == 1 and not streams),
            Gives(inbox, n),
        )
        inbox.waiting = yields.flush
        if o.yields and not streams and n > 1:
            yields.watch()
        if n > 1 and not streams:
            gives.watch()
        whole = o.yields or set(columns) <= once  # constants only: value or stream call (N→1)
        fast_gen = (
            o.yields
            and not states
            and resume is None
            and inspect.isgeneratorfunction(fn)
            and not (streams and n == 1)
        )
        try:
            if fast_gen:
                col_vals = list(columns.values())
                one_col, pos_ok = len(col_vals) == 1, _pos_ok(fn, names)
                if one_col and pos_ok and not streams:
                    for i, v0 in enumerate(col_vals[0]):
                        if not (i & 63) and not gives.take(i):
                            break
                        if seeds:
                            seed_all(seeds[i])
                        yields.row = i
                        yields.put_gen(fn(v0))
                elif one_col and pos_ok and len(streams) == 1:
                    s0 = next(iter(streams.values()))
                    for i, v0 in enumerate(col_vals[0]):
                        if not (i & 63) and not gives.take(i):
                            break
                        if seeds:
                            seed_all(seeds[i])
                        yields.row = i
                        yields.put_gen(fn(v0, s0))
                elif pos_ok and col_vals:
                    for i, tup in enumerate(zip(*col_vals, strict=True)):
                        if not (i & 63) and not gives.take(i):
                            break
                        if seeds:
                            seed_all(seeds[i])
                        yields.row = i
                        yields.put_gen(fn(*tup, **streams) if streams else fn(*tup))
                else:
                    for i, r in enumerate(rows):
                        if not (i & 63) and not gives.take(i):
                            break
                        if seeds:
                            seed_all(seeds[i])
                        yields.row = i
                        yields.put_gen(fn(**r, **streams) if streams else fn(**r))
            else:
                for i, r in enumerate(rows):
                    if not gives.take(i):
                        break
                    if seeds:
                        seed_all(seeds[i])
                    yields.row = i
                    if whole:
                        try:
                            value = await _invoke(fn, {**r, **streams}, yields)
                        except BaseException:
                            yields.stop.set(), yields.flush()
                            raise
                        if streams and n == 1 or value is not None or not o.yields:
                            yields.flush()
                            if n == 1 and not o.yields:
                                return (i, value)
                            inbox.reply({"Return": {"row": i, "read": inbox.read()}}, {"value": [value]})
                        continue
                    try:
                        value, error = fn(**r, **streams), None
                        value = value if type(value) in _PLAIN else await _settle(value, yields)
                    except Exception as e:
                        if n == 1 or isinstance(e, MemoryError):
                            finished.stop.set()
                            raise
                        value, error = None, json.dumps(_error(e)["Error"])
                    finished.add(value, error)
        finally:
            gives.stop.set()
        yields.stop.set(), yields.flush()
    if not (o.yields or set(columns) <= once):
        finished.stop.set(), finished.send()
    return None


def _rows(inbox: Inbox, fn, columns: dict, seeds, finished: Finished, off: int = 0) -> bool:
    """Plain row op call: loop, seeds, give-ups and replies run natively (`call_rows`)."""
    names, handed = list(columns), [False]

    def gave(k: int) -> None:
        handed[0] = True
        inbox.send({"Gave": off + k})

    pos = _pos_ok(fn, names)
    error = lambda e: json.dumps(_error(e)["Error"])
    args = (names, list(columns.values()), seeds, SEEDS, error, finished.reply, gave, QUICK, SLOW)
    _native.call_rows(fn, *args, pos)
    return handed[0]


def _batch_values(o: LoadedOp, values, rows: int):
    gen = inspect.isgenerator(values) or inspect.isasyncgen(values)
    if gen or not hasattr(values, "__len__"):
        what = "a generator" if gen else type(values).__qualname__
        msg = f"batch op {o.name} returned {what} for {rows} rows; it returns a list of one value per row"
        raise TypeError(msg)
    if len(values) != rows:
        msg = f"batch op {o.name} returned {len(values)} values for {rows} rows; it returns one per row"
        raise ValueError(msg)
    return values


def _send_stats(inbox: Inbox, start: float, gpu: float = 0.0, **extra) -> None:
    inbox.send(
        {
            "Stats": {
                "worker_s": time.perf_counter() - start,
                "gpu_seconds": gpu,
                **_tensor().mem_stats(),
                **extra,
            }
        }
    )


def _mark(call_key: str, event: str) -> None:
    sys.stdout.flush(), sys.stderr.flush()
    for fd in (1, 2):
        os.write(fd, f"\x1ffg {call_key} {event}\n".encode())


@contextlib.contextmanager
def _marked(call_key: str):
    _mark(call_key, "start")
    try:
        yield
    finally:
        _mark(call_key, "end")
