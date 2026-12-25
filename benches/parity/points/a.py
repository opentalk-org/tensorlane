"""A: transfer. Every point transforms bytes (XOR with the salt) so outputs really change:
identity copies would measure value reuse, not transfer. Values up to 64 KiB are `bytes`
cells (inline, packed into table objects); larger ones are blobs. Both sides return a CRC32
of each output, computed by the same function, as the fingerprint."""

from .base import MIB, Point, add

GEN = '''from collections.abc import Iterator
from pathlib import Path
import tempfile

import numpy as np


def block(i: int, size: int) -> bytes:
    return np.random.default_rng(i).integers(0, 256, size, dtype=np.uint8).tobytes()


def cells(n: int, size: int) -> list[bytes]:
    return [block(i, size) for i in range(n)]


def files(n: int, size: int) -> Iterator[Path]:
    root = Path(tempfile.mkdtemp())
    for i in range(n):
        path = root / str(i)
        with open(path, "wb") as f:
            done = 0
            while done < size:  # bounded memory for multi-GiB values
                step = min(64 << 20, size - done)
                f.write(block(i * 1000 + done, step))
                done += step
        yield path
'''

LEAF = '''from dataclasses import dataclass
from pathlib import Path
import tempfile
import zlib

import numpy as np

from ops._types import Cell, File

CHUNK = 16 << 20


def xor_cell(data: bytes, salt: int) -> Cell:
    out = (np.frombuffer(data, np.uint8) ^ np.uint8(salt)).tobytes()
    return Cell(data=out, crc=zlib.crc32(out))


def xor_file(src: Path, salt: int) -> File:
    crc = 0
    dest = Path(tempfile.mkdtemp()) / "out"
    with open(src, "rb") as f, open(dest, "wb") as g:
        while chunk := f.read(CHUNK):
            out = (np.frombuffer(chunk, np.uint8) ^ np.uint8(salt)).tobytes()
            crc = zlib.crc32(out, crc)
            g.write(out)
    return File(data=dest, crc=crc)
'''


def flow(n: int, size: int):
    blob = size > 64 << 10
    def files(salt: int) -> dict:
        source = f"files({n}, {size})" if blob else f"cells({n}, {size})"
        func = "xor_file" if blob else "xor_cell"
        return {
            "ops/gen.py": GEN,
            "ops/leaf.py": LEAF,
            "flow.tlane": (
                "type Cell { data: bytes, crc: int }\n"
                "type File { data: blob, crc: int }\n"
                'from "ops/gen.py" import cells, files\n'
                f'from "ops/leaf.py" import {func}\n'
                f"let input = {source}\n"
                f"let out = {func}(input.value, salt = {salt})\n"
                "tune * { replicas = 4 }\n"
            ),
        }
    return files


def point(id: str, title: str, n: int, size: int, profile: str = "200ms", **extra) -> Point:
    return Point(
        id=id, family="A", title=title, profile=profile, files=flow(n, size),
        seeds=["flow.tlane:input"], target="flow.tlane:out", table="flow.tlane:out",
        columns={"crc": "num"}, py_setup=("a", "setup", {"n": n, "size": size}),
        py_job=("a", "transform", {"n": n, "size": size}), payload_bytes=2 * n * size,
        floor={"count": n, "size": size}, input_rows=n, **extra)


add(
    point("A1", "64 KiB values x 256 (inline limit)", 256, 64 << 10, series="A-size"),
    point("A2", "64 KiB + 1 values x 256 (first blob size)", 256, (64 << 10) + 1),
    point("A3", "4 MiB values x 64 (pack limit)", 64, 4 * MIB, series="A-size"),
    point("A4", "32 MiB values x 8 (single-PUT limit)", 8, 32 * MIB, series="A-size"),
    point("A5", "64 MiB values x 4 (multipart)", 4, 64 * MIB, series="A-size"),
    point("A6", "1 GiB value x 1", 1, 1024 * MIB, series="A-size", min_pairs=3, max_pairs=6),
    point("A7", "256 MiB value x 1, flat memory", 1, 256 * MIB, series="A-size", min_pairs=4, max_pairs=8),
    point("A8", "1,000 x 1 MiB blobs", 1000, MIB, min_pairs=4, max_pairs=8),
    point("A9", "10,000 x 4 KiB small values", 10_000, 4 << 10),
    point("A10", "1 GiB value under a 100 Mbit/s cap", 1, 1024 * MIB, profile="200ms-100mbit", min_pairs=2, max_pairs=3),
    point("A11", "256 MiB value at 0 ms (local ceiling)", 1, 256 * MIB, profile="0ms", min_pairs=4, max_pairs=8),
)
