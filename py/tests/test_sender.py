"""Joined per-parent frames: order, bounds and prompt release."""
import socket
import time

import pyarrow as pa

from tensorlane import _sender
from tensorlane._transport import frame as read_frame
from tensorlane._values import output_plan
from test_worker import schema


def parent_frame(plan, parent, values):
    writer = plan.writer((), {b"tl.parent": str(parent).encode()})
    for value in values:
        writer.push(value)
    return next(iter(writer.take()))


def done_frame(plan, parent):
    return plan.empty({b"tl.parent": str(parent).encode(), b"tl.done": b"1"})[0]


def received(sock):
    """Every byte-framed batch the sender wrote, as (metadata, values)."""
    out = []
    sock.setblocking(False)
    while True:
        try:
            tag = sock.recv(1)
        except BlockingIOError:
            return out
        assert tag == b"B"
        sock.setblocking(True)
        with pa.ipc.open_stream(read_frame(sock)) as reader:
            batch = reader.read_next_batch()
        out.append((dict(batch.schema.metadata), batch.column(0).to_pylist()))
        sock.setblocking(False)


def plain_frame(plan, value):
    writer = plan.writer((), {})
    writer.push(value)
    return next(iter(writer.take()))


def test_fast_parents_join_in_order_and_other_frames_release_them_first():
    plan = output_plan(None, {"": schema(value="Int")}, None, 0, [])
    ours, theirs = socket.socketpair()
    rows = {"": 0}
    send = _sender.Sender(ours, False, rows)
    # A turn's first frame has no earlier write to show a fast producer.
    send(parent_frame(plan, 0, [1, 2]))
    send(done_frame(plan, 1))
    send(parent_frame(plan, 2, [3]))
    send(plain_frame(plan, 9))
    send.finish()
    frames = received(theirs)
    assert [values for _, values in frames] == [[1, 2], [3], [9]]
    assert frames[0][0][b"tl.parent"] == b"0"
    assert frames[1][0][b"tl.parents"] == b"1:0;2:1"
    assert b"tl.parent" not in frames[2][0] and b"tl.parents" not in frames[2][0]
    assert rows == {"": 4}


def test_held_frames_leave_within_the_hold_window_without_more_calls():
    plan = output_plan(None, {"": schema(value="Int")}, None, 0, [])
    ours, theirs = socket.socketpair()
    send = _sender.Sender(ours, False, {"": 0})
    for parent in range(3):
        send(parent_frame(plan, parent, [parent]))
    # Far beyond HOLD_NS, with no further write or control message: a later
    # failure or timeout must not lose these rows.
    time.sleep(0.05)
    assert [v for _, values in received(theirs) for v in values] == [0, 1, 2]


def test_a_held_run_never_exceeds_one_worker_frame():
    plan = output_plan(None, {"": schema(value="Int")}, None, 0, [])
    ours, theirs = socket.socketpair()
    send = _sender.Sender(ours, False, {"": 0})
    for parent in range(_sender.HOLD_ROWS + 5):
        send(parent_frame(plan, parent, [parent]))
    send.finish()
    frames = received(theirs)
    assert all(len(values) <= _sender.HOLD_ROWS for _, values in frames)
    assert [v for _, values in frames for v in values] == list(range(_sender.HOLD_ROWS + 5))
