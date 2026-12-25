"""The same calls for asyncio. Each runs the blocking one on a thread of its
own, and cancelling it closes its connection."""

import asyncio
from collections.abc import AsyncIterator
import threading

from . import client, server as servers
from .actor import Actor
from .client import Branch, Part, Project
from .data import Files, Rows, Table
from .runs import Run, Runs
from .server import Screen, Server
from .wire import Abort, threads

WRAPPED = (Project, Part, Table, Files, Rows, Run, Runs, Actor, Server, Screen)
# They only name something, so nothing is awaited.
NAMES = {"table", "actor", "sql", "inspect", "branch", "service", "project", "logs"}
STREAMS = {"watch", "stream", "batches"}
END = object()


def connect_async(*given, **options):
    return Async(client.connect(*given, **options))


def server_async(*given, **options):
    return Async(servers.server(*given, **options))


async def on_thread(abort, call, *given, **options):
    loop = asyncio.get_running_loop()
    future = loop.create_future()

    def settle(result, error):
        if not future.done():
            future.set_result(result) if error is None else future.set_exception(error)

    def work():
        threads.abort = abort
        try:
            result, error = call(*given, **options), None
        except BaseException as raised:
            result, error = None, raised
        try:
            loop.call_soon_threadsafe(settle, result, error)
        except RuntimeError:
            pass  # the loop is closed and nobody waits

    threading.Thread(target=work, daemon=True).start()
    try:
        return await future
    except asyncio.CancelledError:
        abort.stop()
        raise


async def each(values):
    """Values of a blocking generator, whose waits are aborted when this ends."""
    abort = Abort()
    try:
        while (value := await on_thread(abort, next, values, END)) is not END:
            yield value
    finally:
        abort.stop()


def blocking(values, loop):
    """An async iterable as input of a blocking call."""
    values = aiter(values)
    while (value := asyncio.run_coroutine_threadsafe(anext(values, END), loop).result()) is not END:
        yield value


def wrap(value):
    return Async(value) if isinstance(value, WRAPPED) else value


class Async:
    def __init__(self, inner):
        self._inner = inner

    def __getattr__(self, name):
        value = getattr(self._inner, name)
        if not callable(value):
            return wrap(value)
        if name in NAMES and not isinstance(self._inner, Actor):
            return lambda *given, **options: wrap(value(*given, **options))

        def prepare(given, options):
            loop = asyncio.get_running_loop()
            if isinstance(self._inner, Actor) and name in ("call", "stream"):
                options["_turn"] = self._inner._turn()
            return [blocking(one, loop) if isinstance(one, AsyncIterator) else one for one in given]

        async def stream(*given, **options):
            async for one in each(value(*prepare(given, options), **options)):
                yield one

        async def call(*given, **options):
            return wrap(await on_thread(Abort(), value, *prepare(given, options), **options))

        return stream if name in STREAMS else call

    async def __aiter__(self):
        async for batch in each(self._inner.batches()):
            for row in batch:
                yield row

    def __repr__(self):
        return f"Async({self._inner!r})"
