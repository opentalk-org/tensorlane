"""The speed matrix (docs/tests.md "Speed matrix"): one test per shape and check, each calling the
shared harness in `shapes.py`: throughput against the plain-script floor, peak RSS when the input
grows 10×, Link bytes copied per input byte, and round trips over a 150 ms store link."""

from pathlib import Path

import pytest
import shapes
from _kit import s3  # noqa: F401  (the S3 fixture)

pytestmark = pytest.mark.speed


@pytest.fixture
def home(tmp_path, monkeypatch) -> Path:
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("FG_NO_REGISTRY", "1")
    monkeypatch.setenv("FG_COMMIT_INTERVAL_MS", "200")
    return tmp_path


def test_speed_row_throughput(home):
    shapes.throughput("row", home)


def test_speed_row_memory_bounded(home):
    shapes.memory_bounded("row", home)


def test_speed_row_copies(home):
    shapes.copies("row", home)


def test_speed_row_150ms(home, s3, monkeypatch):  # noqa: F811
    shapes.link("row", home, s3, monkeypatch)


def test_speed_expand_throughput(home):
    shapes.throughput("expand", home)


def test_speed_expand_memory_bounded(home):
    shapes.memory_bounded("expand", home)


def test_speed_expand_copies(home):
    shapes.copies("expand", home)


def test_speed_expand_150ms(home, s3, monkeypatch):  # noqa: F811
    shapes.link("expand", home, s3, monkeypatch)


def test_speed_reduce_throughput(home):
    shapes.throughput("reduce", home)


def test_speed_reduce_memory_bounded(home):
    shapes.memory_bounded("reduce", home)


def test_speed_reduce_copies(home):
    shapes.copies("reduce", home)


def test_speed_reduce_150ms(home, s3, monkeypatch):  # noqa: F811
    shapes.link("reduce", home, s3, monkeypatch)


def test_speed_stream_throughput(home):
    shapes.throughput("stream", home)


def test_speed_stream_memory_bounded(home):
    shapes.memory_bounded("stream", home)


def test_speed_chain_memory_bounded(home):
    shapes.memory_bounded("chain", home)


def test_speed_stream_copies(home):
    shapes.copies("stream", home)


def test_speed_stream_150ms(home, s3, monkeypatch):  # noqa: F811
    shapes.link("stream", home, s3, monkeypatch)


def test_speed_row_stream_throughput(home):
    shapes.throughput("row_stream", home)


def test_speed_row_stream_memory_bounded(home):
    shapes.memory_bounded("row_stream", home)


def test_speed_row_stream_copies(home):
    shapes.copies("row_stream", home)


def test_speed_row_stream_150ms(home, s3, monkeypatch):  # noqa: F811
    shapes.link("row_stream", home, s3, monkeypatch)


def test_speed_expand_stream_throughput(home):
    shapes.throughput("expand_stream", home)


def test_speed_expand_stream_memory_bounded(home):
    shapes.memory_bounded("expand_stream", home)


def test_speed_expand_stream_copies(home):
    shapes.copies("expand_stream", home)


def test_speed_expand_stream_150ms(home, s3, monkeypatch):  # noqa: F811
    shapes.link("expand_stream", home, s3, monkeypatch)


def test_speed_value_throughput(home):
    shapes.throughput("value", home)


def test_speed_value_memory_bounded(home):
    shapes.memory_bounded("value", home)


def test_speed_value_copies(home):
    shapes.copies("value", home)


def test_speed_value_150ms(home, s3, monkeypatch):  # noqa: F811
    shapes.link("value", home, s3, monkeypatch)


def test_speed_source_throughput(home):
    shapes.throughput("source", home)


def test_speed_source_memory_bounded(home):
    shapes.memory_bounded("source", home)


def test_speed_source_copies(home):
    shapes.copies("source", home)


def test_speed_source_150ms(home, s3, monkeypatch):  # noqa: F811
    shapes.link("source", home, s3, monkeypatch)


def test_speed_actor_throughput(home):
    shapes.throughput("actor", home)


def test_speed_actor_memory_bounded(home):
    shapes.memory_bounded("actor", home)


def test_speed_actor_copies(home):
    shapes.copies("actor", home)


def test_speed_actor_150ms(home, s3, monkeypatch):  # noqa: F811
    shapes.link("actor", home, s3, monkeypatch)


def test_speed_loop_throughput(home):
    shapes.throughput("loop", home)


def test_speed_loop_memory_bounded(home):
    shapes.memory_bounded("loop", home)


def test_speed_loop_copies(home):
    shapes.copies("loop", home)


def test_speed_loop_150ms(home, s3, monkeypatch):  # noqa: F811
    shapes.link("loop", home, s3, monkeypatch)


def test_speed_set_view_throughput(home):
    shapes.throughput("set_view", home)


def test_speed_set_view_memory_bounded(home):
    shapes.memory_bounded("set_view", home)


def test_speed_set_view_copies(home):
    shapes.copies("set_view", home)


def test_speed_set_view_150ms(home, s3, monkeypatch):  # noqa: F811
    shapes.link("set_view", home, s3, monkeypatch)


def test_speed_row_view_throughput(home):
    shapes.throughput("row_view", home)


def test_speed_row_view_memory_bounded(home):
    shapes.memory_bounded("row_view", home)


def test_speed_row_view_copies(home):
    shapes.copies("row_view", home)


def test_speed_row_view_150ms(home, s3, monkeypatch):  # noqa: F811
    shapes.link("row_view", home, s3, monkeypatch)


def test_speed_live_join_throughput(home):
    shapes.throughput("live_join", home)


def test_speed_live_join_memory_bounded(home):
    shapes.memory_bounded("live_join", home)


def test_speed_live_join_copies(home):
    shapes.copies("live_join", home)


def test_speed_live_join_150ms(home, s3, monkeypatch):  # noqa: F811
    shapes.link("live_join", home, s3, monkeypatch)


def test_speed_follow_throughput(home):
    shapes.throughput("follow", home)


def test_speed_follow_memory_bounded(home):
    shapes.memory_bounded("follow", home)


def test_speed_follow_copies(home):
    shapes.copies("follow", home)


def test_speed_follow_150ms(home, s3, monkeypatch):  # noqa: F811
    shapes.link("follow", home, s3, monkeypatch)


def test_speed_by_throughput(home):
    shapes.throughput("by", home)


def test_speed_by_memory_bounded(home):
    shapes.memory_bounded("by", home)


def test_speed_by_copies(home):
    shapes.copies("by", home)


def test_speed_by_150ms(home, s3, monkeypatch):  # noqa: F811
    shapes.link("by", home, s3, monkeypatch)


def test_speed_ranks_throughput(home):
    shapes.throughput("ranks", home)


def test_speed_ranks_memory_bounded(home):
    shapes.memory_bounded("ranks", home)


def test_speed_ranks_copies(home):
    shapes.copies("ranks", home)


def test_speed_ranks_150ms(home, s3, monkeypatch):  # noqa: F811
    shapes.link("ranks", home, s3, monkeypatch)


def test_speed_batch_throughput(home):
    shapes.throughput("batch", home)


def test_speed_batch_memory_bounded(home):
    shapes.memory_bounded("batch", home, base=2 * shapes.N)  # the 1× run fills every worker slot


def test_speed_batch_copies(home):
    shapes.copies("batch", home)


def test_speed_batch_150ms(home, s3, monkeypatch):  # noqa: F811
    shapes.link("batch", home, s3, monkeypatch)


def test_speed_blobs_throughput(home):
    shapes.throughput("blobs", home)


def test_speed_blobs_memory_bounded(home):
    shapes.memory_bounded("blobs", home)


def test_speed_blobs_copies(home):
    shapes.copies("blobs", home)


def test_speed_blobs_150ms(home, s3, monkeypatch):  # noqa: F811
    shapes.link("blobs", home, s3, monkeypatch)
