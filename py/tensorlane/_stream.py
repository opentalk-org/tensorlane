"""Ordered native frames with a single timer per warm worker."""
from collections.abc import AsyncIterator, Iterator
from concurrent.futures import ThreadPoolExecutor
from threading import Event, Lock

from tensorlane_native import FRAME_ROWS

_clock = ThreadPoolExecutor(max_workers=1, thread_name_prefix="tl-flush")
_END = object()


class Stream:
    def __init__(self, emit, alternatives=False):
        self.emit = emit
        self.alternatives = alternatives
        self.lock = Lock()
        self.stop = Event()
        self.writer = self.timer = self.error = None

    def close(self):
        if self.timer:
            self.stop.set()
            self.timer.result()
        if self.error:
            raise self.error

    def flush(self):
        with self.lock:
            if self.error:
                raise self.error
            if self.writer is not None:
                try:
                    self.emit(self.writer)
                except Exception as exc:
                    self.error = exc
                    raise

    def _timer(self):
        while not self.stop.wait(0.010):
            try:
                self.flush()
            except Exception:
                return  # The producer re-raises at flush or close.

    async def prefetch(self, result, writer):
        if isinstance(result, AsyncIterator):
            value = await anext(result, _END)
            if value is _END:
                return 0
            writer.push(value)
            return 1
        if not isinstance(result, Iterator):
            raise TypeError("expected an iterator result")
        return writer.pull(result, 1, self.flush)

    async def drain(self, result, writer, first=None):
        if first is None:
            first = await self.prefetch(result, writer)
        if not first:
            return 0
        self.emit(writer)
        if self.timer is None:
            self.timer = _clock.submit(self._timer)
        self.writer = writer
        count = 1
        try:
            if isinstance(result, AsyncIterator):
                async for value in result:
                    full = writer.push(value)
                    count += 1
                    if self.alternatives or full or count % FRAME_ROWS == 0:
                        self.flush()
                self.flush()
            else:
                width = FRAME_ROWS - 1
                while True:
                    if self.alternatives:
                        width = 1
                    n = writer.pull(result, width, self.flush)
                    count += n
                    self.flush()
                    if n < width:
                        break
                    width = FRAME_ROWS
            return count
        finally:
            with self.lock:
                self.writer = None
