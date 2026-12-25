"""One isolated Python actor instance across exact, ordered worker turns."""

import os
import socket

from . import _actor_context as context
from ._actor_values import decode, encode
from ._invocation import Selection, call, parent_meta
from ._transport import CONTROL, exact, frame, send


def receive_turn(control):
    flags = getattr(socket, "MSG_CMSG_CLOEXEC", 0)
    tag, fds, status, _ = socket.recv_fds(control, 1, 1, flags)
    try:
        if not tag and not fds:
            return None
        if tag != b"T" or len(fds) != 1 or status & socket.MSG_CTRUNC:
            raise ValueError("expected one worker socket")
        turn = socket.socket(fileno=fds[0])
        fds.clear()
        if turn.family != socket.AF_UNIX or turn.type != socket.SOCK_STREAM:
            turn.close()
            raise ValueError("expected a Unix stream")
        return turn
    finally:
        for fd in fds:
            os.close(fd)


def call_site(turn, assigned):
    if isinstance(assigned, dict):
        return assigned
    op = assigned[int.from_bytes(exact(turn, 4), "big")]
    if previous := frame(turn, CONTROL):
        op["previous"] = previous
    return op


def restore(cls, snapshot):
    # The constructor belongs to the first nonempty call of this declaration.
    instance = object.__new__(cls)
    values, generators = context.unpack(bytes(snapshot))
    data = decode(cls, values)
    if hasattr(instance, "state_dict"):
        instance.load_state_dict(data)
    else:
        vars(instance).update(data)
    context.restored(cls, instance, generators)
    if state(instance) != snapshot:
        raise ValueError("actor state was not restored exactly")
    return instance


def state(instance):
    data = instance.state_dict() if hasattr(instance, "state_dict") else vars(instance)
    if not isinstance(data, dict):
        raise TypeError("expected a serializable actor state dictionary")
    if not hasattr(instance, "state_dict") and any(
            layer.__dict__.get("__slots__") for layer in type(instance).__mro__):
        raise TypeError("slotted actors require a state codec")
    return context.pack(instance, encode(data, "actor state", records=True, actor=type(instance)))


class Aborted(Exception):
    """A failed call that a new process may repeat from the state before it."""

    def __init__(self, state):
        super().__init__()
        self.state = state


async def transition(sock, target, invoke, count, delivery, retry, groups):
    writer = delivery.output.writer((), {}) if not delivery.scoped and delivery.mode == "Single" else None
    context.enter(target)
    journal = bytearray(state(target))
    scopes = ((None, {}, ()) for _ in range(count)) if groups is None else groups
    completed = 0
    for index, (rows, metadata, key) in enumerate(scopes):
        try:
            result = await call(invoke, index if groups is None else Selection(index, rows))
            # The body of a generator runs while its rows are delivered.
            if writer is None:
                metadata = parent_meta(index) if delivery.scoped else metadata
                emitted = await delivery.deliver(delivery.output.writer(key, metadata), result)
        except Exception as exc:
            if not retry or index or (groups is None and count != 1):
                raise
            # Journal contains the snapshot from before the failed call.
            raise Aborted(journal) from exc
        if writer is None:
            if delivery.scoped and not emitted:
                delivery.empty({**metadata, b"tl.done": b"1"})
        elif writer.push(result):
            delivery.emit(writer)
        completed += 1
        journal.append(10)
        journal.extend(state(target))
        if len(journal) > CONTROL:
            raise ValueError("actor state exceeds the turn limit")
    if writer is not None:
        delivery.emit(writer)
    context.check(target)
    send(sock, b"J", journal, CONTROL)
    return completed


async def vector_transition(sock, target, invoke, batches, emit, retry):
    """Apply each physical vector in input order. A vector hides the states
    between its rows, so only its last row records the resulting state. The
    other rows stay empty and can never serve as a resume point. A retried
    turn holds exactly one vector; its failure returns the state from before
    the vector so the node can restore it for the next attempt."""
    context.enter(target)
    journal = bytearray(state(target))
    batches = list(batches)
    for parents in batches:
        try:
            await emit(parents, await call(invoke, parents), False)
        except Exception as exc:
            if not retry or len(batches) != 1:
                raise
            raise Aborted(journal) from exc
        journal.extend(b"\n" * len(parents))
        journal.extend(state(target))
        if len(journal) > CONTROL:
            raise ValueError("actor state exceeds the turn limit")
    context.check(target)
    send(sock, b"J", journal, CONTROL)
