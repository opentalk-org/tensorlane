"""One private peer and one ordered actor instance per assigned service."""

import asyncio
import inspect
import json
from math import isfinite
import os
import sys
import tempfile

import pyarrow as pa

from ._actor import restore, state
from ._actor_context import check, construct
from ._actor_values import encode
from ._transport import CONTROL, exact, frame, send
from ._values import Arguments

LIMIT = 64 << 20


def _methods(target):
    methods = {}
    params = {}
    for name, descriptor in inspect.getmembers_static(type(target)):
        if name.startswith("_") or name in {"stop", "state_dict", "load_state_dict"}:
            continue
        if not inspect.isfunction(descriptor):
            continue
        method = descriptor.__get__(target, type(target))
        signature = inspect.signature(method)
        methods[name] = (method, signature)
        params[name] = {
            "params": [(p.name, p.kind.value, p.default is not p.empty)
                       for p in signature.parameters.values()],
            "yields": inspect.isgeneratorfunction(method) or inspect.isasyncgenfunction(method)}
    if not methods:
        raise ValueError("no public actor methods")
    return methods, json.dumps(params).encode()


def _number(text):
    number = float(text)
    if not isfinite(number):
        raise ValueError("nonfinite actor argument")
    return number


def _object(pairs):
    value = dict(pairs)
    if len(value) != len(pairs):
        raise ValueError("duplicate actor argument key")
    return value


def _decode(body):
    # Reject ambiguous objects and nonfinite numbers during the one
    # decode, before any method can observe the values.
    return json.loads(body, parse_float=_number, parse_constant=_number, object_pairs_hook=_object)


class _Input:
    """One argument whose values arrive while its method runs."""

    def __init__(self, channel):
        self._channel = channel
        self._ended = False

    def __iter__(self):
        return self

    __aiter__ = __iter__

    def __next__(self):
        if self._ended:
            raise StopIteration
        tag, body = exact(self._channel, 1), frame(self._channel, LIMIT)
        if tag == b"I":
            return _decode(body)[0]
        if tag != b"Z":
            raise ValueError("invalid actor input")
        self._ended = True
        raise StopIteration

    async def __anext__(self):
        value = await asyncio.to_thread(next, self, self)
        if value is self:
            raise StopAsyncIteration
        return value

    def finish(self):
        """Leave the channel at the next call, wherever the method stopped."""
        if not self._ended:
            send(self._channel, b"Q", b"0")
            for _ in self:
                pass


async def _forward(values, emit):
    async for value in values:
        emit(value)


def _run(loop, result, emit):
    if inspect.isasyncgen(result):
        return loop.run(_forward(result, emit))
    if inspect.isgenerator(result):
        for value in result:
            emit(value)
        return None
    return loop.run(result) if inspect.isawaitable(result) else result


def _calls(channel, methods, target, loop, diagnostic, expected):
    while tag := channel.recv(1):
        if tag not in (b"C", b"N"):
            raise ValueError("invalid actor request tag")
        seq, name, args, kwargs, *streamed = _decode(frame(channel, LIMIT))
        if type(seq) is not int or seq != expected or name not in methods:
            raise ValueError("invalid actor sequence or method")
        if not isinstance(args, list) or not isinstance(kwargs, dict):
            raise ValueError("invalid actor arguments")
        method, signature = methods[name]
        values = _Input(channel) if tag == b"N" else None
        if values is not None:
            field, = streamed
            if field in kwargs:
                raise ValueError("an actor argument is both a value and a stream")
            kwargs[field] = values

        def emit(value, seq=seq):
            send(channel, b"Y", encode([seq, value], "actor result", records=True), LIMIT)
        try:
            signature.bind(*args, **kwargs)
            result = _run(loop, method(*args, **kwargs), emit)
            check(target)
            reply, data = b"V", encode([seq, result], "actor result", records=True)
        except Exception as exc:
            reply, data = b"E", json.dumps([seq, type(exc).__name__, diagnostic(exc).decode()]).encode()
        if values is not None:
            values.finish()
        send(channel, reply, data, LIMIT)
        send(channel, b"J", state(target), LIMIT)
        expected += 1


def serve_actor(control, module_for, diagnostic):
    sys.path.insert(0, os.getcwd())
    try:
        _session(control, module_for, diagnostic)
    except Exception as exc:
        send(control, b"E", diagnostic(exc))
        raise SystemExit(1) from None


def _session(control, module_for, diagnostic):
    spec = json.loads(frame(control, CONTROL))
    position = int.from_bytes(exact(control, 8), "big")
    module = module_for(spec["file"])
    cls = getattr(module, spec["symbol"])
    if not inspect.isclass(cls):
        raise TypeError("expected an actor class")
    hooks = [inspect.getattr_static(cls, name, None) for name in ("state_dict", "load_state_dict")]
    if any(hook is not None for hook in hooks) and not all(map(inspect.isfunction, hooks)):
        raise TypeError("expected paired instance methods state_dict and load_state_dict")
    with tempfile.TemporaryDirectory(prefix="tl-actor-") as temp, asyncio.Runner() as loop:
        if position:
            target = restore(cls, frame(control, LIMIT))
        else:
            inputs = Arguments(module, pa.RecordBatch.from_arrays([], names=[]), control, temp)
            target = construct(cls, lambda: inputs.bind(cls, spec["constructor"])(0))
        methods, signature = _methods(target)
        send(control, b"M", signature, CONTROL)
        send(control, b"J", state(target), LIMIT)
        _calls(control, methods, target, loop, diagnostic, position)
        control.sendall(b"D")
