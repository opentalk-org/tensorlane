"""A warm actor. Its session is one handler at the owner that waits between
calls, and each request continues the one before it."""

from collections.abc import Iterator
from concurrent.futures import Future
import queue
import threading

from .._actor_values import encode as exact
from .errors import ActorError, DefinitionError, NotFound, TensorlaneError
from .runs import recorded
from .values import encode
from .wire import Abort, current, new_key

PART = 256  # values sent in one request
WAKE_S = 0.2  # how often a side of an input looks whether the other one left


def ended():
    turn = Future()
    turn.set_result(None)
    return turn


def pass_on(turn):
    """Give back a turn, which does nothing once its call ended. Without a call, the next one waits for the one before it."""
    before, done = turn
    before.add_done_callback(lambda _: done.done() or done.set_result(None))


class Actor:
    def __init__(self, db, name, *, at=None, commit=None):
        self._db, self.name, self._at = db, name, at
        self._source = recorded(commit or db.commit)
        self._next = self._methods = None
        self._last, self._turns = ended(), threading.Lock()
        # Every use of this handle, also after `close`, has the same state.
        self._lifetime, self._used = new_key(), False  # None once a call was cut off

    def _step(self, operation, *body, abort=None):
        """Records of the next step, keeping where the session goes on."""
        self._next = None
        for line in self._db.wire.stream(operation, *body, abort=abort):
            if "Continue" in line:
                self._next = line["Continue"]
            else:
                yield line

    def _open(self):
        if self._next:
            return
        request = {"lifetime": self._lifetime, "resume": self._used, "name": self.name, "branch": self._at or self._db.at,
                   "user_branch": None, **self._source}
        for line in self._step("OpenActor", encode(request)):
            self._methods = line["Actor"]["methods"]

    def _send(self, call, abort):
        """What a call answers. A session that ended while it waited started nothing, so another one takes over."""
        waited = self._next is not None
        self._open()
        try:
            self._used = self._used or None
            for line in self._step("Continue", encode(self._next), b"\n", call, b"\n", abort=abort):
                self._used = self._used or ("Returned" in line or "Raised" in line) or None
                waited = False
                yield line
        except NotFound:
            if not waited or abort.stopped:
                raise
            yield from self._send(call, abort)
        except TensorlaneError as error:  # it ended in the middle of the call
            error.may_have_happened = True
            raise

    def _turn(self):
        """Calls on one handle keep the order in which they took a turn."""
        done = Future()
        with self._turns:
            before, self._last = self._last, done
        return before, done

    def call(self, method, /, *args, **named):
        return self._dispatch(self._turn(), False, method, *args, **named)

    def stream(self, method, /, *args, **named):
        """The values a method yields. One argument may be an iterator, whose values are sent as they come."""
        return self._dispatch(None, True, method, *args, **named)

    def _dispatch(self, turn, streams, method, /, *args, **named):
        """A call in the turn it took, or one that takes its turn once it is read. `named` may have any name, so nothing of ours is in it."""
        returned = []
        values = self._run(method, args, named, returned, turn)
        if streams:
            return values
        for _ in values:
            pass
        return returned[0] if returned else None

    def _run(self, method, args, named, returned, turn):
        before, done = turn or self._turn()  # a stream nobody reads takes none
        abort, input, broken, raised = current(), Abort(), [], None
        try:
            before.result()
            self._open()
            call = {"method": method, "args": list(args), "kwargs": named}
            at = next((i for i, value in enumerate(args) if isinstance(value, Iterator)), None)
            if at is not None:
                if method not in self._methods:
                    raise NotFound(f"the actor has no method {method!r}", code="NotFound")
                names = [parameter[0] for parameter in self._methods[method]["params"]]
                if len(args) > len(names):
                    raise DefinitionError("the method takes no such input", code="Definition")
                later = dict(zip(names[at + 1:], args[at + 1:]))
                if twice := next((name for name in named if name in later), None):
                    raise TypeError(f"{method!r} got two values for {twice!r}")
                call |= {"args": list(args[:at]), "input": names[at], "kwargs": later | named}
            # A value JSON would change is refused, since the method would get another one.
            call = exact({"Call": call}, "actor argument")
            for line in self._send(call, abort):
                if "Feed" in line:
                    threading.Thread(target=self._feed, args=(line["Feed"], args[at], input, abort, broken), daemon=True).start()
                elif "Yield" in line:
                    yield line["Yield"]
                elif "Raised" in line:  # the session goes on after it, so read how
                    raised = ActorError(line["Raised"]["message"], code="Call", type=line["Raised"]["type"])
                else:
                    returned.append(line["Returned"])
            if raised:
                raise raised
        except Exception:
            if broken:  # why the input ended, which is what broke the call
                raise broken[0] from None
            raise
        finally:
            input.stop()
            done.set_result(None)

    def _feed(self, feed, values, input, call, broken):
        """Send the values as they come, together where they come faster than they are sent."""
        waiting, end = queue.Queue(PART), object()

        def put(value):
            """False once nobody takes it."""
            while not input.stopped:
                try:
                    waiting.put(value, timeout=WAKE_S)
                    return True
                except queue.Full:
                    pass
            return False

        def read():
            try:
                for value in values:
                    if not put(value):
                        return
                put(end)
            except Exception as error:
                put(error)

        try:
            threading.Thread(target=read, daemon=True).start()
            while not input.stopped:
                try:
                    part = [waiting.get(timeout=WAKE_S)]
                except queue.Empty:
                    continue
                while len(part) < PART and part[-1] is not end and not waiting.empty():
                    part.append(waiting.get())
                if failed := next((one for one in part if isinstance(one, Exception)), None):
                    raise failed
                last = part[-1] is end
                sent = b",".join(exact(value, "actor input") for value in (part[:-1] if last else part))
                body = b'{"feed":%s,"values":[%s],"end":%s}' % (encode(feed), sent, encode(last))
                (line,) = self._db.wire.all("Feed", body, abort=input)
                if last or not line["Fed"]:
                    return
        except Exception as error:
            # Input that fails ends the call, which would otherwise wait for more.
            if not input.stopped:
                broken.append(error)
                call.stop()
        finally:
            input.stop()

    def close(self):
        before, done = self._turn()
        before.result()
        try:
            if self._next:
                for _ in self._step("Continue", encode(self._next), b'\n"Close"\n'):
                    pass
        except NotFound:
            pass  # an idle session that made room is closed already
        finally:
            done.set_result(None)
