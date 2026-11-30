"""Blob arguments in workers: a `Path` that keeps its content hash and reads lazily.

`open()` and `read_bytes()` read through ranged fetches with a 256 KiB read-ahead; `os.fspath`
(what libraries open) first fills the local file once, under the call's TMPDIR. A blob
returned untouched keeps its hash and pack location, so it is never read or uploaded again.
A path derived from it (`parent`, `/`) is a plain Path.
"""

import io
import os
import pathlib
from collections.abc import Callable

READ_AHEAD = 256 << 10
_Base = type(pathlib.Path())

Fetch = Callable[[str, bytes | None, int, int], tuple[bytes, int]]  # (hash, at, start, end) → data, len


class _Raw(io.RawIOBase):
    def __init__(self, blob: "Blob"):
        self.blob, self.pos = blob, 0

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def readinto(self, b) -> int:
        size = self.blob.size
        if size is not None and self.pos >= size:
            return 0
        data = self.blob._read(self.pos, self.pos + len(b))
        b[: len(data)] = data
        self.pos += len(data)
        return len(data)

    def seek(self, off: int, whence: int = 0) -> int:
        self.pos = [off, self.pos + off, (self.blob.size or 0) + off][whence]
        return self.pos

    def tell(self) -> int:
        return self.pos


class Blob(_Base):
    @classmethod
    def at(cls, root: str, hash: str, at: bytes | None, fetch: Fetch) -> "Blob":
        local = os.path.join(root, "fg-blobs", hash)
        b = cls(local)
        b.hash, b.pack, b.size, b._fetch, b._filled, b._local = hash, at, None, fetch, False, local
        return b

    def with_segments(self, *segments) -> pathlib.Path:
        return pathlib.Path(*segments)

    def _read(self, start: int, end: int) -> bytes:
        data, self.size = self._fetch(self.hash, self.pack, start, end)
        return data

    def open(self, mode: str = "r", buffering: int = -1, encoding=None, errors=None, newline=None):
        if self._filled or "r" not in mode:
            return open(self._local, mode, buffering, encoding, errors, newline)
        reader = io.BufferedReader(_Raw(self), READ_AHEAD)
        return reader if "b" in mode else io.TextIOWrapper(reader, encoding, errors, newline)

    def read_bytes(self) -> bytes:
        with self.open("rb") as f:
            return f.read()

    def read_text(self, encoding=None, errors=None, newline=None) -> str:
        with self.open("r", encoding=encoding, errors=errors, newline=newline) as f:
            return f.read()

    def __fspath__(self) -> str:
        path = self._local
        if not self._filled:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with self.open("rb") as src, open(path + ".part", "wb") as dst:
                while chunk := src.read(8 << 20):
                    dst.write(chunk)
            os.replace(path + ".part", path)
            self._filled = True
        return path
