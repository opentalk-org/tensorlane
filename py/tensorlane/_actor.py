"""One isolated Python actor instance across exact, ordered worker turns."""

import json
import os
import socket

from ._actor_values import encode
from ._transport import CONTROL, send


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


def restore(cls, snapshot):
    # The constructor belongs to the first nonempty call of this declaration.
    instance = object.__new__(cls)
    data = json.loads(snapshot)
    if hasattr(instance, "state_dict"):
        instance.load_state_dict(data)
    else:
        vars(instance).update(data)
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
    return encode(data, "actor state")


async def transition(sock, target, invoke, call, count, delivery):
    writer = delivery.output.writer((), {})
    journal = bytearray(state(target))
    for index in range(count):
        result = await call(invoke, index)
        full = writer.push(result)
        journal.append(10)
        journal.extend(state(target))
        if len(journal) > CONTROL:
            raise ValueError("actor state exceeds the turn limit")
        if full:
            delivery.emit(writer)
    delivery.emit(writer)
    send(sock, b"J", journal, CONTROL)
