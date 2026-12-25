"""Worker output frames to the node, joining a fast expansion's per-parent frames.

An expansion emits one frame per parent. Frames that arrive less than
`HOLD_GAP_NS` apart are held and travel as one joined frame (`Frame.join`),
which the node splits back before anything else reads them. Holding never
outlives `HOLD_NS`: a flusher thread releases held frames even while user code
runs, so a later failure or timeout cannot lose earlier results. Any other
frame or control message releases them first, preserving order."""

import socket
from threading import Condition, RLock, Thread
from time import perf_counter_ns

from tensorlane_native import FRAME_ROWS, Frame

from . import _transport
from ._transport import _write, send

# A joined frame stays within one worker frame's rows and a few MiB.
HOLD_ROWS = FRAME_ROWS
HOLD_BYTES = 4 << 20
# Frames further apart come from a slow producer and are never held.
HOLD_GAP_NS = 1_000_000
HOLD_NS = 2_000_000

_due = Condition()
_active = None


def _flush():
    while True:
        with _due:
            sender = _active
            wait = sender.wait_ns() if sender else None
            if wait is None or wait > 0:
                _due.wait(None if wait is None else wait / 1e9)
                continue
        sender.release()


Thread(target=_flush, name="tl-frames", daemon=True).start()


class Sender:
    """`sender(frame)` sends or holds one frame; `finish()` ends the turn."""

    def __init__(self, sock, shared, rows, sample=False):
        global _active
        self.sock, self.shared, self.rows = sock, shared, rows
        self.start = perf_counter_ns() if sample else None
        self.transport_ns = 0
        self.held, self.held_rows, self.held_bytes, self.since, self.last = [], 0, 0, 0, 0
        # Taking and sending held frames is one step, so frames keep their order.
        self.lock = RLock()
        with _due:
            _active = self
        _transport.release_held = self.release

    def transfer(self, payload):
        if isinstance(payload, int):
            with _write:
                if socket.send_fds(self.sock, [b"F"], [payload]) != 1:
                    raise OSError("failed to transfer worker descriptor")
        else:
            send(self.sock, b"B", payload)

    def deliver(self, frame):
        before = perf_counter_ns() if self.start is not None else 0
        port, count = frame.transfer(self.shared, self.transfer)
        if self.start is not None:
            self.transport_ns += perf_counter_ns() - before
        self.rows[port] += count

    def wait_ns(self):
        """Nanoseconds until held frames are due; None when nothing is held."""
        with self.lock:
            return HOLD_NS - (perf_counter_ns() - self.since) if self.held else None

    def release(self):
        with self.lock:
            frames, self.held, self.held_rows, self.held_bytes = self.held, [], 0, 0
            if frames:
                self.deliver(frames[0] if len(frames) == 1 else Frame.join(frames))

    def __call__(self, frame):
        now = perf_counter_ns()
        with self.lock:
            fast, self.last = now - self.last < HOLD_GAP_NS, now
            if frame.parent is None or not fast:
                self.release()
                self.deliver(frame)
                return
            joins = not self.held or (
                self.held[0].schema_key == frame.schema_key
                and self.held_rows + frame.rows <= HOLD_ROWS
                and self.held_bytes + frame.nbytes <= HOLD_BYTES
            )
            if not joins:
                self.release()
            if not self.held:
                self.since = now
            self.held.append(frame)
            self.held_rows += frame.rows
            self.held_bytes += frame.nbytes
        with _due:
            _due.notify()

    def finish(self):
        """Sends held frames, so the counts are final; returns compute time."""
        self.release()
        return perf_counter_ns() - self.start - self.transport_ns if self.start is not None else None
