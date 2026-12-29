"""The same calls for asyncio. Each runs the blocking one on a thread of its
own, and cancelling it closes its connection."""

import asyncio
from collections.abc import AsyncIterable
from contextlib import aclosing
from functools import partial
import inspect
import threading

from . import client, server as servers
from .actor import Actor, pass_on
from .admin import Part
from .client import Project
from .data import Files, Rows, Table
from .runs import Run, Runs
from .server import Screen, Server
from .wire import Abort, threads

WRAPPED = (Project, Part, Table, Files, Rows, Run, Runs, Actor, Server, Screen)
# They only name something, so nothing is awaited.
NAMES = {"table", "actor", "sql", "inspect", "branch", "service", "project", "logs", "on", "of"}
STREAMS = {"watch", "stream", "batches"}
END = object()


def connect_async(*given, **options):
    return Async(client.connect(*given, **options))


def server_async(*given, **options):
    return Async(servers.server(*given, **options))


def anonymous_async(*given, **options):
    return Async(servers.anonymous(*given, **options))


async def on_thread(call, abort, /, *given):
    loop = asyncio.get_running_loop()
    future = loop.create_future()

    def settle(result, error):
        if not future.done():
            future.set_result(result) if error is None else future.set_exception(error)

    def work():
        threads.abort = abort
        try:
            result, error = call(*given), None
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


async def each(values, release=lambda: None):
    """Values of a blocking generator, which is closed when this ends, and its connection with it."""
    abort, busy, cut = Abort(), threading.Lock(), False

    def ahead():
        with busy:
            return next(values, END)

    def close():
        with busy:
            values.close()
            release()

    try:
        while (value := await on_thread(ahead, abort)) is not END:
            yield value
    except asyncio.CancelledError:
        cut = True
        raise
    finally:
        if cut:  # a thread is still in `ahead`, maybe waiting for an earlier call, and nobody waits for that
            threading.Thread(target=close, daemon=True).start()
        elif inspect.getgeneratorstate(values) == inspect.GEN_SUSPENDED:
            abort.stop()
            await on_thread(close, abort)
        else:
            close()


class Input:
    """An async iterable as input of a blocking call. Its state is only touched on the loop, so it needs no lock."""

    def __init__(self, values, loop):
        self._values, self._loop, self._reading, self._closed = aiter(values), loop, None, False

    def __iter__(self):
        return self

    def __next__(self):
        value = asyncio.run_coroutine_threadsafe(self._read(), self._loop).result()
        if value is END:
            raise StopIteration
        return value

    async def _read(self):
        if self._closed:  # an error and not an end, which would pass for complete input
            raise asyncio.CancelledError
        self._reading = asyncio.current_task()
        value = await anext(self._values, END)
        if self._closed:  # the iterator took the cancellation for its end
            raise asyncio.CancelledError
        return value

    async def close(self):
        """End the thread that waits for the next value, and then the iterator itself."""
        self._closed = True
        if self._reading:
            self._reading.cancel()
            await asyncio.wait([self._reading])
        if aclose := getattr(self._values, "aclose", None):
            await aclose()


def plain(value, loop):
    """An argument as the blocking call takes it."""
    if isinstance(value, Async):
        return iter(value._inner) if isinstance(value._inner, Rows) else value._inner
    return Input(value, loop) if isinstance(value, AsyncIterable) else value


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
            """The blocking call, what gives back the turn of one that never began, and the inputs to close after it."""
            loop = asyncio.get_running_loop()
            given = [plain(one, loop) for one in given]
            options = {key: plain(one, loop) for key, one in options.items()}
            inputs = [one for one in (*given, *options.values()) if isinstance(one, Input)]
            if not isinstance(self._inner, Actor) or name not in ("call", "stream"):
                return partial(value, *given, **options), lambda: None, inputs
            turn = self._inner._turn()
            return partial(self._inner._dispatch, turn, name == "stream", *given, **options), partial(pass_on, turn), inputs

        async def stream(*given, **options):
            begin, release, inputs = prepare(given, options)
            try:
                try:
                    values = begin()
                except BaseException:
                    release()
                    raise
                async with aclosing(each(values, release)) as values:
                    async for one in values:
                        yield one
            finally:
                for one in inputs:
                    await one.close()

        async def call(*given, **options):
            begin, release, inputs = prepare(given, options)

            def run():
                try:
                    return begin()
                finally:
                    release()

            try:
                return wrap(await on_thread(run, Abort()))
            except Exception:  # also that no thread could start
                release()
                raise
            finally:
                for one in inputs:
                    await one.close()

        return stream if name in STREAMS else call

    async def __aiter__(self):
        async with aclosing(each(self._inner.batches())) as batches:
            async for batch in batches:
                for row in batch:
                    yield row

    def __repr__(self):
        return f"Async({self._inner!r})"
