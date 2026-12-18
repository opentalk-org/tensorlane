"""One private peer and one ordered actor instance per assigned service."""

import asyncio
import inspect
import json
import os
import sys
import tempfile

import pyarrow as pa

from ._actor import restore, state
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
        if inspect.isgeneratorfunction(method) or inspect.isasyncgenfunction(method):
            continue
        signature = inspect.signature(method)
        methods[name] = (method, signature)
        params[name] = [(p.name, p.kind.value, p.default is not p.empty)
                        for p in signature.parameters.values()]
    if not methods:
        raise ValueError("no public actor methods")
    return methods, json.dumps(params).encode()


def _calls(channel, methods, target, loop, diagnostic, expected):
    while tag := channel.recv(1):
        if tag != b"C":
            raise ValueError("invalid actor request tag")
        seq, name, args, kwargs = json.loads(frame(channel, LIMIT))
        if type(seq) is not int or seq != expected or name not in methods:
            raise ValueError("invalid actor sequence or method")
        if not isinstance(args, list) or not isinstance(kwargs, dict):
            raise ValueError("invalid actor arguments")
        method, signature = methods[name]
        signature.bind(*args, **kwargs)
        try:
            result = method(*args, **kwargs)
            if inspect.isawaitable(result):
                result = loop.run(result)
            reply, data = b"V", encode([seq, result], "actor result", records=True)
        except Exception as exc:
            reply, data = b"E", json.dumps([seq, type(exc).__name__, diagnostic(exc).decode()]).encode()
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
            target = inputs.bind(cls, spec["constructor"])(0)
        methods, signature = _methods(target)
        send(control, b"M", signature, CONTROL)
        send(control, b"J", state(target), LIMIT)
        _calls(control, methods, target, loop, diagnostic, position)
        control.sendall(b"D")
