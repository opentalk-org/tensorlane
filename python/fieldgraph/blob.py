"""Blobs: lazy content-hashed `Path`s with ranged read-ahead; `os.fspath` materializes once.

An untouched blob keeps its hash and pack location. A directory is a canonical tar (K21) whose first
member is `./`, unpacked on `os.fspath` so `blob / "a.txt"` reads a member.
"""

import contextlib
import io
import json
import os
import pathlib
import shutil
import sys
import tarfile
import tempfile
import uuid
from collections.abc import Callable

import blake3

MAIN = "__fg_main__"
_bundle: list[str] = []


def use_bundle(bundle_path: str | None) -> bool:
    """Puts a call's bundle first on `sys.path`, unpacked once into `<dir>/bundles/<hash>/`."""
    out = bundle_path and bundle_path.removesuffix(".tar.zst")
    if not out or _bundle == [out]:
        return False
    if not os.path.isdir(out):
        stage = os.path.join(os.path.dirname(out), f".{os.path.basename(out)}.{os.getpid()}")
        try:
            import pyarrow as pa

            os.makedirs(stage, exist_ok=True)
            with (
                pa.OSFile(bundle_path) as f,
                pa.CompressedInputStream(f, "zstd") as z,
                tarfile.open(fileobj=z, mode="r|") as tar,
            ):
                tar.extractall(stage, filter=_member)
            os.rename(stage, out)
        except OSError:
            if not os.path.isdir(out):
                raise
        finally:
            shutil.rmtree(stage, ignore_errors=True)
    for old in _bundle:
        sys.path.remove(old)
        inside = lambda m: (getattr(m, "__file__", None) or "").startswith(old + os.sep)  # noqa: B023
        for name in [n for n, m in sys.modules.items() if inside(m)]:
            del sys.modules[name]
    switched, _bundle[:] = bool(_bundle), [out]
    sys.path.insert(0, out)
    return switched


def _member(member: tarfile.TarInfo, dest: str) -> tarfile.TarInfo:
    outside = os.path.isabs(member.name) or ".." in member.name.split("/")
    if outside or not (member.isfile() or member.isdir()):
        raise ValueError(f"bundle member {member.name!r} is outside the bundle or not a file")
    return tarfile.data_filter(member, dest)


READ_AHEAD, MAX_AHEAD = 256 << 10, 2 << 20
_Base = type(pathlib.Path())
Fetch = Callable[[str, bytes | None, int, int], tuple[bytes, int]]
_PACK_FDS: dict[str, int] = {}
_BLOB_FILES: dict[str, dict[str, str]] = {}


def _pack_fd(at: bytes) -> tuple[int, int, int] | None:
    if not (pack_dir := os.environ.get("FG_PACK_DIR")):
        return None
    u = lambda s, e: int.from_bytes(at[s:e], "little")
    pack, off, size = u(0, 4), u(4, 10), u(10, 16)
    key = f"{pack_dir}/{pack & 0xFF:02x}/{pack:016x}.pack"
    if (fd := _PACK_FDS.get(key)) is None:
        try:
            fd = os.open(key, os.O_RDONLY)
        except OSError:
            return None
        if len(_PACK_FDS) >= 32:
            os.close(_PACK_FDS.pop(next(iter(_PACK_FDS))))
        _PACK_FDS[key] = fd
    return fd, off, size


def _pack_read(at: bytes, start: int, end: int) -> bytes | None:
    if (info := _pack_fd(at)) is None:
        return None
    fd, off, size = info
    lo, hi = min(start, size), min(end, size)
    return b"" if lo >= hi else os.pread(fd, hi - lo, off + lo)


class _Raw(io.RawIOBase):
    def __init__(self, blob: "Blob"):
        self.blob, self.pos = blob, 0
        self.buf, self.buf_at, self.window = memoryview(b""), 0, READ_AHEAD
        self._local = _pack_fd(blob.pack) if blob.pack is not None else None

    readable = seekable = lambda self: True

    def readinto(self, b) -> int:
        if self._local is not None:
            fd, off, size = self._local
            if (rem := size - self.pos) <= 0:
                return 0
            if len(b) <= rem:
                n = os.preadv(fd, (b,), off + self.pos)
            else:
                mv = memoryview(b)
                n = os.preadv(fd, (mv[:rem],), off + self.pos)
            self.pos += n
            return n
        if self.blob.size is not None and self.pos >= self.blob.size:
            return 0
        end = self.buf_at + len(self.buf)
        if not (self.buf_at <= self.pos < end):
            seq = bool(self.buf) and self.pos == end
            self.window = min(self.window * 2, MAX_AHEAD) if seq else READ_AHEAD
            self.buf_at = self.pos
            data = self.blob._read(self.pos, self.pos + max(len(b), self.window))
            if not data:
                self.buf = memoryview(b"")
                return 0
            self.buf = memoryview(data)
        off = self.pos - self.buf_at
        take = min(len(b), len(self.buf) - off)
        b[:take] = self.buf[off : off + take]
        self.pos += take
        return take

    def seek(self, off: int, whence: int = 0) -> int:
        if whence == 2 and self.blob.size is None:
            self.blob._read(0, 0)
        self.pos = [off, self.pos + off, (self.blob.size or 0) + off][whence]
        if not (self.buf_at <= self.pos < self.buf_at + len(self.buf)):
            self.window = READ_AHEAD
        return self.pos


class Blob(_Base):
    @classmethod
    def at(cls, root: str, hash: str, at: bytes | None, name: str | None, fetch: Fetch) -> "Blob":
        local = os.path.join(root, "fg-blobs", hash, name or hash)
        b, size = cls(local), int.from_bytes(at[10:16], "little") if at else None
        b.hash, b.pack, b.size, b._fetch, b._filled, b._local = hash, at, size, fetch, False, local
        b.blob_name = name
        return b

    def with_segments(self, *segments) -> pathlib.Path:
        return pathlib.Path(*(os.fspath(s) if s is self else s for s in segments))

    def _read(self, start: int, end: int) -> bytes:
        if self.pack is not None and (local := _pack_read(self.pack, start, end)) is not None:
            return local
        data, self.size = self._fetch(self.hash, self.pack, start, end)
        return data

    def open(self, mode: str = "r", buffering: int = -1, encoding=None, errors=None, newline=None):
        if self._filled or "r" not in mode:
            return open(self._local, mode, buffering, encoding, errors, newline)
        raw = _Raw(self)
        reader = io.BufferedReader(raw, (1 << 20) if raw._local is not None else READ_AHEAD)
        return reader if "b" in mode else io.TextIOWrapper(reader, encoding, errors, newline)

    def read_bytes(self) -> bytes:
        if self._filled:
            return pathlib.Path(self._local).read_bytes()
        if self.size is not None and self.size <= MAX_AHEAD:
            return self._read(0, self.size)
        with self.open("rb") as f:
            return f.read()

    def __fspath__(self) -> str:
        path = self._local
        if self._filled:
            return path
        parent = os.path.dirname(path)
        root = os.path.dirname(parent)
        root_map = _BLOB_FILES.get(root)
        if root_map is not None and (canon := root_map.get(self.hash)) is not None:
            try:
                with contextlib.suppress(FileExistsError):
                    if canon != path:
                        os.link(canon, path)
                self._filled = True
                return path
            except OSError:
                root_map.pop(self.hash, None)
        if not os.path.exists(path):
            part = f"{path}.{os.getpid()}.part"
            if not os.path.isdir(parent):
                os.makedirs(parent, exist_ok=True)
            if self.size is not None and self.size <= MAX_AHEAD:
                data = self._read(0, self.size)
                if _is_dir_manifest(data):
                    self._materialize_manifest(data, root, part, path)
                    self._filled = True
                    return path
                if not _is_dir_tar(data[:512]):
                    with open(part, "wb") as f:
                        f.write(data)
                    os.replace(part, path)
                    if root_map is None:
                        if len(_BLOB_FILES) >= 4:
                            _BLOB_FILES.pop(next(iter(_BLOB_FILES)))
                        root_map = _BLOB_FILES[root] = {}
                    if len(root_map) < 4096:
                        root_map[self.hash] = path
                    self._filled = True
                    return path
            head, pos = b"", 0
            with open(part, "wb") as dst:
                while self.size is None or pos < self.size:
                    if not (chunk := self._read(pos, pos + MAX_AHEAD)):
                        break
                    head = head or chunk[:512]
                    dst.write(chunk)
                    pos += len(chunk)
            if _is_dir_manifest(head):
                data = pathlib.Path(part).read_bytes()
                os.remove(part)
                self._materialize_manifest(data, root, part, path)
                self._filled = True
                return path
            if _is_dir_tar(head):
                with tarfile.open(part) as tar:
                    tar.extractall(part + ".d", filter="data")
                os.remove(part)
                part += ".d"
            try:
                os.replace(part, path)
            except OSError:
                shutil.rmtree(part) if os.path.isdir(part) else os.remove(part)
        self._filled = True
        return path

    def _materialize_manifest(self, data: bytes, root: str, part: str, path: str) -> None:
        manifest = json.loads(data)
        stage = part + ".d"
        os.makedirs(stage, exist_ok=True)
        try:
            for entry in manifest["entries"]:
                rel = entry["p"]
                if os.path.isabs(rel) or ".." in rel.split("/"):
                    raise ValueError(f"directory manifest member {rel!r} escapes root")
                dst = os.path.join(stage, rel)
                if entry.get("d"):
                    os.makedirs(dst, exist_ok=True)
                    continue
                os.makedirs(os.path.dirname(dst), exist_ok=True)
                at_hex = entry.get("at")
                at_bytes = bytes.fromhex(at_hex) if at_hex else None
                member = Blob.at(os.path.dirname(root), entry["h"], at_bytes, None, self._fetch)
                src = os.fspath(member)
                try:
                    os.link(src, dst)
                except OSError:
                    shutil.copy2(src, dst)
            os.replace(stage, path)
        except OSError:
            if not os.path.isdir(path):
                raise
        finally:
            shutil.rmtree(stage, ignore_errors=True)


DIR_MANIFEST_MAGIC = b'{"_fg_dir":1,"entries":['


def _is_dir_manifest(head: bytes) -> bool:
    return head.startswith(DIR_MANIFEST_MAGIC)


def _hash_file(path: os.PathLike | str) -> str:
    digest = blake3.blake3(max_threads=blake3.blake3.AUTO)
    if os.path.getsize(path) <= 32 << 20:
        digest.update_mmap(path)
    else:
        mv = memoryview(buf := bytearray(4 << 20))
        with open(path, "rb") as f:
            while n := f.readinto(buf):
                digest.update(mv[:n])
    return digest.hexdigest()


def _dir_manifest(root: pathlib.Path, blobs: dict | None) -> tuple[str, pathlib.Path]:
    """Directory `root` as a canonical per-file manifest (zero tar copy, hardlink-materializable)."""
    entries: list[dict] = []
    for p in sorted(root.rglob("*"), key=lambda x: x.relative_to(root).as_posix()):
        rel = p.relative_to(root).as_posix()
        if p.is_dir():
            entries.append({"p": rel, "d": 1})
        elif p.is_file():
            h = _hash_file(p)
            entries.append({"p": rel, "h": h, "s": p.stat().st_size})
            if blobs is not None and h not in blobs:
                blobs[h] = p
        else:
            raise ValueError(f"cannot store {p} in a directory blob: only files and directories")
    raw = json.dumps({"_fg_dir": 1, "entries": entries}, separators=(",", ":"), sort_keys=True).encode()
    dir_hash = blake3.blake3(raw).hexdigest()
    out = pathlib.Path(tempfile.gettempdir()) / "fieldgraph-dirs" / f"{dir_hash}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    if not out.is_file():
        tmp = out.with_suffix(f".{os.getpid()}.tmp")
        tmp.write_bytes(raw)
        os.replace(tmp, out)
    return dir_hash, out


def _is_dir_tar(head: bytes) -> bool:
    return len(head) == 512 and head[:100].rstrip(b"\0") == b"./" and head[257:262] == b"ustar"


def tar_dir(root: pathlib.Path) -> pathlib.Path:
    """Directory `root` as a canonical tar file (K21), its first member `./`."""
    out = pathlib.Path(tempfile.gettempdir()) / "fieldgraph-dirs" / f"{uuid.uuid4().hex}.tar"
    out.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(out, "w", format=tarfile.USTAR_FORMAT) as tar:
        for p in [root, *sorted(root.rglob("*"), key=lambda p: p.relative_to(root).as_posix())]:
            info = tar.gettarinfo(p, "./" + p.relative_to(root).as_posix() if p != root else "./")
            if not (p.is_file() or p.is_dir()):
                raise ValueError(f"cannot store {p} in a directory blob: only files and directories")
            info.mtime, info.uid, info.gid, info.uname, info.gname = 0, 0, 0, "", ""
            info.mode, info.type = (0o755, tarfile.DIRTYPE) if p.is_dir() else (0o644, tarfile.REGTYPE)
            info.size, info.linkname = (p.stat().st_size if p.is_file() else 0), ""
            if p.is_dir():
                tar.addfile(info)
            else:
                with open(p, "rb") as f:
                    tar.addfile(info, f)
    return out


BLOB_INLINE_MAX = 64 * 1024


def bytes_cell(data: bytes, blobs: dict | None) -> dict:
    """Auto-offload `bytes` > 64 KiB to content-addressed blob storage; keep smaller bytes inline."""
    if len(data) <= BLOB_INLINE_MAX:
        return {"hash": None, "name": None, "inline": data, "at": None}
    h = blake3.blake3(data).hexdigest()
    if blobs is not None and h not in blobs:
        root = pathlib.Path(tempfile.gettempdir()) / "fieldgraph-blobs"
        root.mkdir(parents=True, exist_ok=True)
        dest = root / f"{h}.{uuid.uuid4().hex}.bin"
        dest.write_bytes(data)
        blobs[h] = dest
    return {"hash": h, "name": None, "inline": None, "at": None}


def cleanup_staged(paths: dict[str, str]) -> None:
    """Remove temporary staged `bytes_blob` files after an ingest RPC completes."""
    staged = str(pathlib.Path(tempfile.gettempdir()) / "fieldgraph-blobs")
    for p in paths.values():
        if p.startswith(staged):
            with contextlib.suppress(OSError):
                os.unlink(p)


def cell(path, blobs: dict | None) -> dict:
    """A blob cell; a blob read in untouched keeps its hash, name and location without being read."""
    if isinstance(path, Blob):
        return {"hash": path.hash, "name": path.blob_name, "at": path.pack}
    name = pathlib.Path(path).name or None
    if os.path.isdir(path):
        h, manifest_path = _dir_manifest(pathlib.Path(path), blobs)
        if blobs is not None:
            blobs[h] = manifest_path
        return {"hash": h, "name": name, "at": None}
    h = _hash_file(path)
    if blobs is not None:
        blobs[h] = pathlib.Path(path)
    return {"hash": h, "name": name, "at": None}
