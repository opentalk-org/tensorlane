"""One Unix socket, length-prefixed controls and one Arrow IPC stream per batch."""

import fcntl
import json
import os
import socket
import struct
from contextlib import closing

import pyarrow as pa

FRAME = 256 << 20
CONTROL = 16 << 20
# Some standalone Python builds omit these Linux UAPI constants.
ADD_SEALS = getattr(fcntl, "F_ADD_SEALS", 1033)
GET_SEALS = getattr(fcntl, "F_GET_SEALS", 1034)
SEALS = 0x01 | 0x02 | 0x04 | 0x08  # SEAL, SHRINK, GROW, WRITE


def exact(sock, size):
    buf = bytearray(size)
    pending = memoryview(buf)
    while pending:
        n = sock.recv_into(pending)
        if not n:
            raise EOFError("worker socket closed")
        pending = pending[n:]
    return bytes(buf)


def frame(sock, limit=FRAME):
    size, = struct.unpack(">I", exact(sock, 4))
    if size > limit:
        raise ValueError("incoming frame too large")
    return exact(sock, size)


def send(sock, tag, data, limit=FRAME):
    if len(data) > limit:
        raise ValueError("outgoing frame too large")
    sock.sendall(tag + struct.pack(">I", len(data)))
    sock.sendall(data)


def receive(sock):
    op = json.loads(frame(sock, CONTROL))
    tag, fds, flags, _ = socket.recv_fds(sock, 1, 1, getattr(socket, "MSG_CMSG_CLOEXEC", 0))
    try:
        if flags & socket.MSG_CTRUNC:
            raise ValueError("truncated worker file descriptors")
        if tag == b"F" and len(fds) == 1:
            fd = fds[0]
            if os.fstat(fd).st_size > FRAME or fcntl.fcntl(fd, GET_SEALS) & SEALS != SEALS:
                raise ValueError("expected bounded sealed descriptor")
            source = pa.memory_map(f"/proc/self/fd/{fd}", "r")
        elif tag == b"B" and not fds:
            source = pa.BufferReader(frame(sock))
        else:
            raise ValueError("expected one Arrow frame")
        with source, pa.ipc.open_stream(source) as reader:
            batch = reader.read_next_batch()
            if next(reader, None) is not None:
                raise ValueError("expected a single batch")
        return op, batch, tag == b"F"
    finally:
        for fd in fds:
            os.close(fd)


def write_batch(sock, batch, shared):
    if batch.nbytes > FRAME:
        raise ValueError("worker batch too large")
    if shared and hasattr(os, "memfd_create"):
        try:
            fd = os.memfd_create("tl-arrow", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING)
        except OSError:
            pass
        else:
            with os.fdopen(fd, "wb") as file:
                with pa.ipc.new_stream(file, batch.schema) as writer:
                    writer.write_batch(batch)
                file.flush()
                if file.tell() > FRAME:
                    raise ValueError("worker batch too large")
                fcntl.fcntl(fd, ADD_SEALS, SEALS)
                if socket.send_fds(sock, [b"F"], [fd]) != 1:
                    raise OSError("failed to transfer worker descriptor")
            return
    with closing(pa.BufferOutputStream()) as sink:
        with pa.ipc.new_stream(sink, batch.schema) as writer:
            writer.write_batch(batch)
        send(sock, b"B", sink.getvalue())
