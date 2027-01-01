"""One Unix socket, length-prefixed controls and one Arrow IPC stream per batch."""

import fcntl
import json
import os
import socket
import struct
import sys
from threading import Lock

import pyarrow as pa

from tensorlane_native import FRAME

CONTROL = 16 << 20
# Some standalone Python builds omit these Linux UAPI constants.
GET_SEALS = getattr(fcntl, "F_GET_SEALS", 1034)
SEALS = 0x01 | 0x02 | 0x04 | 0x08  # SEAL, SHRINK, GROW, WRITE
# One connection per worker. A partial iterator flush can overlap a blob RPC.
_write = Lock()


def exact(sock, size):
    buf = bytearray(size)
    pending = memoryview(buf)
    while pending:
        n = sock.recv_into(pending)
        if not n:
            raise EOFError(f"worker socket closed (fd={sock.fileno()}, blocking={sock.getblocking()})")
        pending = pending[n:]
    return bytes(buf)


def frame(sock, limit=FRAME):
    size, = struct.unpack(">I", exact(sock, 4))
    if size > limit:
        raise ValueError("incoming frame too large")
    return exact(sock, size)


# Releases the active sender's held frames (`_sender`): any other message on
# the socket must follow them.
release_held = None


def send_raw(sock, header, data=None):
    if release_held is not None:
        release_held()
    with _write:
        sock.sendall(header)
        if data is not None:
            sock.sendall(data)


def send(sock, tag, data, limit=FRAME):
    if len(data) > limit:
        raise ValueError("outgoing frame too large")
    send_raw(sock, tag + struct.pack(">I", len(data)), data)


def receive(sock):
    op = json.loads(frame(sock, CONTROL))
    batch, shared = receive_batch(sock)
    return op, batch, shared


def _decode_batch(source):
    with source, pa.ipc.open_stream(source) as reader:
        batch = reader.read_next_batch()
        # Arrow also accepts EOF without a trailer. A worker frame must end
        # exactly at the stream terminator after the first record batch.
        if source.read(8) != b"\xff" * 4 + b"\x00" * 4 or source.tell() != source.size():
            raise ValueError("expected a single batch")
    return batch


def receive_batch(sock):
    if sys.platform != "linux":
        tag = exact(sock, 1)
        if tag != b"B":
            raise ValueError(f"expected inline Arrow frame (tag={tag!r})")
        return _decode_batch(pa.BufferReader(frame(sock))), False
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
            raise ValueError(f"expected one Arrow frame (tag={tag!r}, fds={len(fds)}, flags={flags:#x})")
        return _decode_batch(source), tag == b"F"
    finally:
        for fd in fds:
            os.close(fd)


def completion(scopes, rows, compute_ns=None):
    if scopes >= 1 << 64 or any(n >= 1 << 64 for n in rows.values()):
        raise OverflowError("worker count exceeds uint64")
    result = {"scopes": scopes, "rows": rows}
    if compute_ns is not None:
        result["compute_ns"] = compute_ns
    data = json.dumps(result, separators=(",", ":")).encode()
    if len(data) > CONTROL:
        raise ValueError("worker completion too large")
    return data
