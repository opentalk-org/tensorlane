"""Client end of an assigned actor's private session. No leaf imports."""

from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor
import secrets
from threading import BoundedSemaphore, Condition, Lock, Thread, current_thread
from weakref import finalize

from ._actor_values import encode
from ._peer import LIMIT as _LIMIT, Peer

_MAX_CALLS = 64
_EXCEPTIONS = {cls.__name__: cls for cls in (TypeError, ValueError, RuntimeError,
                                             KeyError, IndexError, ArithmeticError)}


class _Call(Future):
    """Keep synchronous user callbacks off the reply reader."""

    def __init__(self, executor, slots):
        super().__init__()
        self._executor = executor
        self._slots = slots

    def add_done_callback(self, fn):
        if self.done():
            return super().add_done_callback(fn)
        if not self._slots.acquire(blocking=False):
            raise RuntimeError("actor callback queue full")

        def run():
            try:
                fn(self)
            finally:
                self._slots.release()

        def dispatch(_):
            self._executor.submit(run)
        super().add_done_callback(dispatch)


class _Session:
    def __init__(self, client, name, peer):
        self._callbacks = ThreadPoolExecutor(max_workers=1)
        self._callback_slots = BoundedSemaphore(_MAX_CALLS)
        self._submit = Lock()
        self._changed = Condition()
        self._outgoing = deque()
        self._pending = deque()
        self._next = self._retained = 0
        self._closed = False
        self._reconnecting = False
        self._last_attempt = None
        self._client = client
        self._name = name
        self._lifetime = secrets.token_hex(16).encode()
        self._peer = peer
        try:
            self._peer.start(self._lifetime, False)
            if self._peer.position:
                raise RuntimeError("expected a fresh actor")
            self.signatures = self._peer.signatures
            self._start_writer()
        except BaseException:
            self._peer.interrupt()
            self._peer.close()
            raise
        self._reader = Thread(target=self._receive, daemon=True)
        self._reader.start()

    def _start_writer(self):
        self._peer.socket.sendall(b"S")
        self._writer = Thread(target=self._send, args=(self._peer,), daemon=True)
        self._writer.start()

    def submit(self, owner, name, args, kwargs):
        self.signatures[name].bind(*args, **kwargs)
        with self._submit:
            with self._changed:
                self._changed.wait_for(lambda: self._closed or (
                    not self._reconnecting and len(self._pending) < _MAX_CALLS))
                if self._closed:
                    raise RuntimeError("actor stopped")
            while True:
                body = encode([self._next, name, list(args), kwargs], "actor arguments")
                size = len(body)
                if size > _LIMIT:
                    raise ValueError("actor arguments exceed 64 MiB")
                with self._changed:
                    if self._closed:
                        raise RuntimeError("actor stopped")
                    if self._reconnecting or self._retained + size > _LIMIT:
                        # Release unadmitted bytes, then recheck mutable input
                        # when enough credit becomes available.
                        del body
                        self._changed.wait_for(lambda: self._closed or (
                            not self._reconnecting and self._retained + size <= _LIMIT))
                        if self._closed:
                            raise RuntimeError("actor stopped")
                        continue
                    future = _Call(self._callbacks, self._callback_slots)
                    future.set_running_or_notify_cancel()
                    self._outgoing.append(body)
                    # Keep temporary handles and exact replay bytes until the reply.
                    self._pending.append((self._next, future, body, owner))
                    self._retained += size
                    self._next += 1
                    self._changed.notify_all()
                    return future

    def _send(self, peer):
        try:
            while True:
                with self._changed:
                    self._changed.wait_for(lambda: self._closed or self._reconnecting or self._outgoing)
                    if self._closed or self._reconnecting:
                        return
                    body = self._outgoing.popleft()
                peer.send(b"C", body)
                del body
        except OSError:
            peer.interrupt()

    def _deliver(self):
        tag, body = self._peer.receive()
        if tag == b"V":
            seq, value = body
            setter = Future.set_result
        elif tag == b"E":
            seq, kind, detail = body
            value = _EXCEPTIONS.get(kind, RuntimeError)(detail)
            setter = Future.set_exception
        else:
            raise ValueError("invalid actor reply tag")
        with self._changed:
            if type(seq) is not int or not self._pending or self._pending[0][0] != seq:
                raise ValueError("out-of-order actor reply")
            _, future, request, owner = self._pending.popleft()
            self._retained -= len(request)
            del request
            self._changed.notify_all()
        setter(future, value)

    def _recover(self):
        with self._changed:
            if self._closed or self._next == 0 or self._last_attempt == self._next:
                return False
            self._last_attempt = self._next
            self._reconnecting = True
            self._outgoing.clear()
            self._changed.notify_all()
        self._peer.interrupt()
        self._writer.join()
        self._peer.close()
        with self._changed:
            if self._closed:
                return False
            self._peer = peer = Peer(self._client, self._name)
        peer.start(self._lifetime, True)
        if (peer.signatures != self.signatures
                or not self._next - len(self._pending) <= peer.position <= self._next):
            return False
        # A prior attempt may have sealed calls whose replies were lost.
        # Only replay exact requests covered by that prefix. All remaining
        # pending effects are uncertain and must not be re-executed.
        while self._pending and self._pending[0][0] < peer.position:
            peer.send(b"L", self._pending[0][2])
            self._deliver()
        with self._changed:
            if self._closed or self._pending:
                return False
            self._reconnecting = False
            self._start_writer()
            self._changed.notify_all()
        return True

    def _receive(self):
        try:
            while True:
                try:
                    self._deliver()
                except (OSError, EOFError):
                    if not self._recover():
                        break
        except (OSError, EOFError, ValueError, TypeError, RuntimeError, IndexError):
            pass
        finally:
            if not self._closed:
                self._peer.interrupt()
            self._disconnect()

    def _disconnect(self):
        with self._changed:
            self._closed = True
            pending = self._pending
            self._pending = deque()
            self._outgoing.clear()
            self._changed.notify_all()
        for _, future, _, _ in pending:
            future.set_exception(RuntimeError("actor disconnected, call outcome uncertain"))

    def stop(self):
        with self._changed:
            graceful = not self._closed and not self._pending and not self._reconnecting
            self._closed = True
        self._disconnect()
        if graceful:
            self._peer.finish()
        else:
            self._peer.interrupt()
        for thread in (self._reader, self._writer):
            if thread is not current_thread():
                thread.join()
        self._callbacks.shutdown(wait=False)
        self._peer.close()


class Actor:
    """Lazy handle. Result timeouts leave assigned calls in flight."""

    def __init__(self, client, name):
        self._client = client
        self._name = name
        self._lock = Lock()
        self._opening = None
        self._startup = Lock()
        self._session = None
        self._stopped = False

    def _open(self):
        # Serialize first lookups. Keep the handle lock available to cancel
        # an arbitrarily slow constructor through its launcher pipe.
        with self._startup:
            with self._lock:
                if self._stopped:
                    raise RuntimeError("actor stopped")
                if self._session is not None:
                    return self._session
                self._opening = peer = Peer(self._client, self._name)
            try:
                session = _Session(self._client, self._name, peer)
            except Exception:
                with self._lock:
                    self._opening = None
                    if self._stopped:
                        raise RuntimeError("actor stopped") from None
                raise
            with self._lock:
                self._opening = None
                if not self._stopped:
                    self._session = session
                    self._cleanup = finalize(self, session.stop)
                    return session
            session.stop()
            raise RuntimeError("actor stopped")

    def __getattr__(self, name):
        if name.startswith("_") or name not in self._open().signatures:
            raise AttributeError(name)

        def call(*args, **kwargs):
            return self._session.submit(self, name, args, kwargs)
        return call

    def stop(self):
        with self._lock:
            self._stopped = True
            opening = self._opening
            cleanup = self._cleanup if self._session is not None else None
        if opening is not None:
            opening.interrupt()
        if cleanup is not None:
            cleanup()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.stop()
