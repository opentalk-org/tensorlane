"""A read-only Path-compatible worker handle. Passing it through needs no I/O."""

import io
from threading import RLock
import os
from pathlib import Path
import stat
import struct
import tarfile
from tempfile import NamedTemporaryFile, TemporaryDirectory, mkdtemp

from ._transport import CONTROL, exact, frame, send, send_raw
from ._upload import check_file, stored_directory

READ_AHEAD = 256 << 10
# Replies on the worker channel have no request ID. Keep each transaction
# intact when synchronous row calls run on several threads.
_channel = RLock()


class Scratch(os.PathLike):
    """A worker call's scratch directory, created when a value first needs a
    file. Most calls never do: making and removing a directory on every call
    cost a fifth of a small-row worker's time (parity R2)."""

    def __init__(self, prefix):
        self.prefix, self.directory = prefix, None

    def __fspath__(self):
        if self.directory is None:
            self.directory = TemporaryDirectory(prefix=self.prefix)
        return self.directory.name

    def __enter__(self):
        return self

    def __exit__(self, *_):
        if self.directory is not None:
            self.directory.cleanup()


class BlobReader(io.RawIOBase):
    def __init__(self, blob):
        self.blob = blob
        self.position = 0

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        self._checkClosed()
        return self.position

    def seek(self, offset, whence=0):
        self._checkClosed()
        base = (0, self.position, self.blob.size)
        if whence not in (0, 1, 2) or base[whence] + offset < 0:
            raise ValueError("invalid blob seek")
        self.position = base[whence] + offset
        return self.position

    def read(self, size=-1):
        self._checkClosed()
        end = self.blob.size
        if size is not None and size >= 0:
            end = min(end, self.position + size)
        blocks = []
        while self.position < end:
            stop = min(end, self.position + (16 << 20))
            block = self.blob.range(self.position, stop)
            if len(block) != stop - self.position:
                raise EOFError("short blob read")
            blocks.append(block)
            self.position = stop
        return b"".join(blocks)

    def readinto(self, target):
        data = self.read(len(target))
        target[:len(data)] = data
        return len(data)


class Blob(os.PathLike):
    def __init__(self, sock, descriptor, temp, *, inline=False):
        self.sock, self.temp = sock, temp
        self.descriptor = None if inline else descriptor
        self.size = len(descriptor) if inline else int.from_bytes(descriptor[44:], "little")
        self.path = None
        self.small = descriptor if inline else None

    def __deepcopy__(self, memo):
        return self  # Read-only descriptor bound to the same worker channel.

    @property
    def content_key(self):
        """Group repeated handles without materializing files or using placement hints."""
        if self.descriptor is None:
            return ("inline", self.small)
        return ("stored", self.descriptor[:32], self.size)

    def range(self, start, end):
        with _channel:
            if self.descriptor is None or self.size <= READ_AHEAD:
                if self.small is None:
                    send_raw(self.sock, b"R" + self.descriptor + struct.pack(">QQ", 0, self.size))
                    self.small = frame(self.sock, self.size)
                return self.small[start:end]
            send_raw(self.sock, b"R" + self.descriptor + struct.pack(">QQ", start, end))
            return frame(self.sock, end - start)

    def stat(self, *, follow_symlinks=True):
        if self.path is not None:
            return Path(self.path).stat(follow_symlinks=follow_symlinks)
        return os.stat_result((stat.S_IFREG | 0o444, 0, 0, 1, 0, 0, self.size, 0, 0, 0))

    def open(self, mode="r", buffering=-1, encoding=None, errors=None, newline=None):
        if mode not in ("rb", "r", "rt"):
            raise ValueError("blobs are read-only")
        raw = BlobReader(self)
        if buffering == 0 and mode == "rb":
            return raw
        reader = io.BufferedReader(raw, READ_AHEAD if buffering <= 1 else buffering)
        if mode == "rb":
            return reader
        return io.TextIOWrapper(reader, encoding=encoding, errors=errors, newline=newline)

    def read_bytes(self):
        with self.open("rb") as f:
            return f.read()

    def read_text(self, encoding=None, errors=None):
        with self.open("r", encoding=encoding, errors=errors) as f:
            return f.read()

    def __fspath__(self):
        with _channel:
            if self.path is None and self.descriptor is not None and os.environ.get("TL_FUSE") == "1":
                send_raw(self.sock, b"M" + self.descriptor)
                self.path = self._unpack(os.fsdecode(frame(self.sock, CONTROL)))
            if self.path is None:
                with NamedTemporaryFile(dir=self.temp, delete=False) as out, self.open("rb") as src:
                    while block := src.read(1 << 20):
                        out.write(block)
                self.path = self._unpack(out.name)
            return self.path

    def _unpack(self, filename):
        with open(filename, "rb") as src:
            if not stored_directory(src.read(512)):
                return filename
        with tarfile.open(filename, mode="r:") as archive:
            root = archive.next()
            if root is None or not root.isdir():
                raise ValueError("invalid directory blob")
            directory = Path(mkdtemp(dir=self.temp))
            for member in archive:
                if not (member.isdir() or member.isfile()) or member.issym() or member.islnk():
                    raise ValueError("directory blob contains links or special files")
                dest = directory / member.name
                if Path(member.name).is_absolute() or ".." in Path(member.name).parts:
                    raise ValueError("directory blob path escapes extraction directory")
                if member.isdir():
                    dest.mkdir(parents=True, exist_ok=True)
                else:
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    with archive.extractfile(member) as source, dest.open("xb") as target:
                        while block := source.read(1 << 20):
                            target.write(block)
        return str(directory)

    def __str__(self):
        return os.fspath(self)

    def __truediv__(self, path):
        return Path(self) / path

    def exists(self, *, follow_symlinks=True):
        if self.path is None:
            return True
        return os.path.exists(self.path) if follow_symlinks else os.path.lexists(self.path)

    def iterdir(self):
        return Path(self).iterdir()

    def joinpath(self, *parts):
        return Path(self).joinpath(*parts)

    def glob(self, pattern):
        return Path(self).glob(pattern)

    def rglob(self, pattern):
        return Path(self).rglob(pattern)

    def is_dir(self):
        return Path(self).is_dir()

    def is_file(self):
        return Path(self).is_file()


def publish(sock, value):
    with _channel:
        if isinstance(value, Blob):
            if value.descriptor is not None:
                return value.descriptor
            if value.size <= 4 << 20:
                send(sock, b"W", value.small)
                return exact(sock, 52)
        if not isinstance(value, os.PathLike):
            raise TypeError("expected a Path for blob output")
        path = Path(value).resolve(strict=True)
        if path.is_relative_to(Path.cwd()):
            name = path.relative_to(Path.cwd())
        elif "TMPDIR" in os.environ and path.is_relative_to(Path(os.environ["TMPDIR"]).resolve()):
            name = path
        else:
            raise ValueError("blob output escapes repository or worker TMPDIR")
        if path.is_dir():
            send(sock, b"T", os.fsencode(name), CONTROL)
            return exact(sock, 52)
        if not path.is_file():
            raise ValueError("blob output must be a regular file or directory")
        with path.open("rb") as source:
            check_file(source)
        if path.stat().st_size > 4 << 20:
            send(sock, b"P", os.fsencode(name), CONTROL)
        else:
            with path.open("rb") as source:
                data = source.read((4 << 20) + 1)
            if len(data) > 4 << 20:
                raise OSError("blob changed during upload")
            send(sock, b"W", data)
        return exact(sock, 52)
