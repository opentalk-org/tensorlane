"""Worker responses as the node reads them: joined frames split per parent."""

import fcntl
import json
import os
import socket

import pyarrow as pa


def receive(sock, size):
    data = sock.recv(size, socket.MSG_WAITALL)
    assert len(data) == size
    return data


def payload(sock):
    return receive(sock, int.from_bytes(receive(sock, 4), "big"))


# Per-parent frames split from a joined worker frame, not yet returned.
_split = {}


def split(batch):
    """Per-parent frames of a joined frame, rebuilt as the node does."""
    runs = batch.schema.metadata.get(b"tl.parents")
    if runs is None:
        return [batch]
    base = {k: v for k, v in batch.schema.metadata.items() if k != b"tl.parents"}
    pieces, offset = [], 0
    for run in runs.decode().split(";"):
        parent, rows = run.split(":")
        meta = {**base, b"tl.parent": parent.encode()} | ({b"tl.done": b"1"} if rows == "0" else {})
        piece = batch.slice(offset, int(rows))
        pieces.append(pa.record_batch(piece.columns, schema=piece.schema.with_metadata(meta)))
        offset += int(rows)
    assert offset == batch.num_rows
    return pieces


def response(sock, shared=True, *, terminal=None):
    if _split.get(sock):
        batch = _split[sock].pop(0)
        return batch.schema.metadata[b"tl.port"].decode(), batch
    tag, fds, _, _ = socket.recv_fds(sock, 1, 1)
    if tag == b"D":
        assert not fds
        result = json.loads(payload(sock))
        assert set(result) == {"scopes", "rows"} and type(result["rows"]) is dict
        assert all(type(n) is int and 0 <= n < 1 << 64 for n in [result["scopes"], *result["rows"].values()])
        assert terminal is None or result == terminal
        return None
    if tag == b"E":
        return payload(sock).decode()
    if shared:
        assert tag == b"F"
        fd, = fds
        assert fcntl.fcntl(fd, 1034) & 15 == 15
        src = pa.memory_map(f"/proc/self/fd/{fd}", "r")
        os.close(fd)
    else:
        assert tag == b"B"
        src = pa.BufferReader(payload(sock))
    with src, pa.ipc.open_stream(src) as stream:
        batch, *rest = split(*list(stream))
    _split[sock] = rest
    return batch.schema.metadata[b"tl.port"].decode(), batch
