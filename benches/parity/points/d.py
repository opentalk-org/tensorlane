"""D: streaming. `total(double(source()))` with a temporary intermediate: Tensorlane must stream
values between iterators and upload nothing but the one stored result (zero temporary PUTs).
The script is the equivalent in-process generator pipeline plus one PUT."""

from .base import Point, add
from .common import flow

LEAF = '''from collections.abc import Iterator


def source(n: int) -> Iterator[int]:
    for i in range(n):
        yield (i * 2654435761) % 1000003


def double(x: int, salt: int) -> int:
    return 2 * x + salt


def total(xs: Iterator[int]) -> int:
    return sum(xs)


def total_list(xs: list[int]) -> int:
    return sum(xs)
'''

HEAD = 'from "ops/leaf.py" import source, double, total, total_list\n'


def stream(id, title, n, reducer="total", **extra):
    body = (f"temp let src = source({n})\ntemp let d = double(src.value, salt = {{salt}})\n"
            f"let out = {reducer}(d.value group all)\n")
    return Point(id=id, family="D", title=title, files=flow(HEAD + body, {"ops/leaf.py": LEAF}), deps=False,
                 target="flow.tlane:out", table="flow.tlane:out", columns={"value": "num"},
                 py_job=("d", "stream", {"n": n}), budget={"PUT": 1}, input_rows=n,
                 budget_source="design D: zero temporary PUTs; one stored result", **extra)


add(
    stream("D1", "1M items streamed through a temp map into an Iterator reducer", 1_000_000, min_pairs=4, max_pairs=8),
    stream("D2", "10k items streamed (latency-bound)", 10_000),
    stream("D3", "1M items into a list reducer (closure barrier)", 1_000_000, reducer="total_list",
           min_pairs=4, max_pairs=8),
)


# D4: transports between processes. Two hosted nodes (pools `a` and `b`) force the temporary
# intermediate across nodes, so it travels peer to peer (or through the relay) instead of
# through object storage. The script equivalent of a two-machine split hands the intermediate
# over through object storage (PUT then GET). All loopback TCP is shaped, peer links included.
SPLIT = """import zlib

import numpy as np


def blocks(n: int, size: int) -> list[bytes]:
    return [np.random.default_rng(i).integers(0, 256, size, dtype=np.uint8).tobytes() for i in range(n)]


def xor(data: bytes, salt: int) -> bytes:
    return (np.frombuffer(data, np.uint8) ^ np.uint8(salt)).tobytes()


def crc_of(data: bytes) -> int:
    return zlib.crc32(data)
"""

BLOCKS, BLOCK = 16, 16 << 20


def split(id, title, node_env, pools=("a", "b")):
    a, b = pools
    body = ('from "ops/split.py" import blocks, xor, crc_of\n'
            f"store let src = blocks({BLOCKS}, {BLOCK})\ntemp let mid = xor(src.value, salt = {{salt}})\n"
            "let out = crc_of(mid.value)\n"
            f'tune blocks {{ profile = "{a}" }}\ntune xor {{ profile = "{a}" }}\ntune crc_of {{ profile = "{b}" }}\n')
    labels = sorted(set(pools))
    topology = {"pools": {name: [name] for name in labels}, "shape_all": True,
                "nodes": [{**node_env, "TL_NODE_LABELS": name} for name in labels]}
    return Point(id=id, family="D", title=title, files=flow(body, {"ops/split.py": SPLIT}), deployment="hosted",
                 seeds=["flow.tlane:src"], target="flow.tlane:out", table="flow.tlane:out", columns={"value": "num"},
                 py_setup=("d", "split_setup", {"n": BLOCKS, "size": BLOCK}),
                 py_job=("d", "split", {"n": BLOCKS}), payload_bytes=BLOCKS * BLOCK, input_rows=BLOCKS, tune={"topology": topology},
                 check=no_temporary_upload, min_pairs=4, max_pairs=8)


def no_temporary_upload(records, row):
    """The temporary intermediate must never reach object storage."""
    uploads = [r for r in records if r["method"] in ("PUT", "POST") and "/blobs/" in r["key"]]
    return [f"{len(uploads)} payload uploads of a temporary intermediate"] if uploads else []


add(
    split("D4a", "256 MiB temporary intermediate between two nodes, peer to peer",
          {"TL_PEER_ADDR": "127.0.0.1"}),
    split("D4b", "256 MiB temporary intermediate between two nodes through the relay", {"TL_PEER_RELAY": "1"}),
    split("D4c", "256 MiB temporary intermediate between worker processes of one node (shared memory)",
          {}, pools=("a", "a")),
    Point(id="D4d", family="D", title="64 MiB stored table read by a local client over host.sock (shared memory)",
          profile="0ms", deployment="local", mode="client",
          files=flow('from "ops/split.py" import blocks\nstore let out = blocks(64, 1048576)\n', {"ops/split.py": SPLIT}),
          seeds=["flow.tlane:out"], table="flow.tlane:out", columns={"value": "len"},
          query='SELECT value FROM "flow.tlane:out"',
          py_setup=("d", "client_shm_setup", {"n": 64, "size": 1 << 20}),
          py_job=("d", "client_shm", {}), payload_bytes=64 << 20, min_pairs=4, max_pairs=8),
)
