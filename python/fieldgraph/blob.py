"""Blobs: a `Path` that keeps its content hash and reads lazily, in workers and the client.

`open()` and `read_bytes()` read through ranged fetches with a 256 KiB read-ahead; `os.fspath`
(what libraries open) first fills the local file once, under the call's TMPDIR (the client's
cache). A blob returned untouched keeps its hash and pack location, so it is never read or
uploaded again. A path derived from it (`parent`, `/`) is a plain Path. A directory is stored as a
canonical tar (K21: sorted paths, mtime 0, uid/gid 0) whose first member is `./`; `os.fspath`
unpacks it, so `blob / "a.txt"` reads a member.
"""

import ast
import io
import os
import pathlib
import shutil
import subprocess
import sys
import tarfile
import tempfile
import types
import uuid
from collections.abc import Callable

import blake3
import pyarrow as pa

from fieldgraph import walker

READ_AHEAD = 256 << 10
BUNDLE_LIMIT = 64 << 20  # source and lockfile bytes; more is data that belongs in a table or blob
MAIN = "__fg_main__"  # a client's `__main__` script, as the bundle holds it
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
    def at(cls, root: str, hash: str, at: bytes | None, name: str | None, fetch: Fetch) -> "Blob":
        """Blob `hash` stored at `at`, filled at `<root>/fg-blobs/<hash>/<name>` (`name`: the file it was
        made from, else the hash)."""
        local = os.path.join(root, "fg-blobs", hash, name or hash)
        b = cls(local)
        size = int.from_bytes(at[10:16], "little") if at else None  # `at` = pack u32, off u48, len u48
        b.hash, b.pack, b.size, b._fetch, b._filled, b._local = hash, at, size, fetch, False, local
        b.blob_name = name
        return b

    def with_segments(self, *segments) -> pathlib.Path:
        # `blob / name` starts from the blob itself: fill (or unpack) it first.
        return pathlib.Path(*(os.fspath(s) if s is self else s for s in segments))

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
        if not self._filled and not os.path.exists(path):
            os.makedirs(os.path.dirname(path), exist_ok=True)
            part = f"{path}.{os.getpid()}.part"
            with self.open("rb") as src, open(part, "wb") as dst:
                while chunk := src.read(8 << 20):
                    dst.write(chunk)
            if _is_dir_tar(part):
                with tarfile.open(part) as tar:
                    tar.extractall(part + ".d", filter="data")
                os.remove(part)
                part += ".d"
            try:
                os.replace(part, path)
            except OSError:  # another reader filled it first
                shutil.rmtree(part) if os.path.isdir(part) else os.remove(part)
        self._filled = True
        return path


def _is_dir_tar(path: str) -> bool:
    with open(path, "rb") as f:
        head = f.read(512)
    return len(head) == 512 and head[:100].rstrip(b"\0") == b"./" and head[257:262] == b"ustar"


def tar_dir(root: pathlib.Path) -> pathlib.Path:
    """Directory `root` as a canonical tar file (K21), its first member `./`; files and directories only."""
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
                continue
            with open(p, "rb") as f:
                tar.addfile(info, f)
    return out


def bundle(ops) -> tuple[str, pathlib.Path]:
    """The job's code as one blob: the project modules the ops' code reached, the project modules
    those import (so the worker's import succeeds), their packages' `__init__.py`, and the nearest
    `uv.lock`, as a canonical tar (sorted paths, mtime 0, uid/gid 0) compressed with zstd. Paths
    are module paths, so the unpacked directory goes on `sys.path`; `__main__` is `__fg_main__.py`.
    Returns its BLAKE3 hex hash and a local file holding it; over `BUNDLE_LIMIT` it fails naming the
    directory."""
    files, todo = {}, []
    for o in ops:
        todo += [sys.modules[m] for m in o.walk.modules if m in sys.modules]
    while todo:
        mod = todo.pop()
        path, name = getattr(mod, "__file__", None), MAIN if mod.__name__ == "__main__" else mod.__name__
        if not path or not path.endswith(".py") or walker._kind(mod) != "project" or path in files.values():
            continue
        files[name.replace(".", "/") + ("/__init__.py" if path.endswith("__init__.py") else ".py")] = path
        parent = name.rpartition(".")[0]
        refs = [
            getattr(v, "__module__", None) for v in vars(mod).values() if not isinstance(v, types.ModuleType)
        ]
        todo += [v for v in vars(mod).values() if isinstance(v, types.ModuleType)]
        todo += [sys.modules[r] for r in {parent, *refs} if r and r in sys.modules]
    lock = next(
        (
            d / "uv.lock"
            for d in [pathlib.Path.cwd(), *pathlib.Path.cwd().parents]
            if (d / "uv.lock").is_file()
        ),
        None,
    )
    files.update({"uv.lock": str(lock)} if lock else {})
    size = sum(os.path.getsize(f) for f in files.values())
    if size > BUNDLE_LIMIT:
        where = os.path.commonpath([os.path.dirname(f) for f in files.values()]) if files else os.getcwd()
        raise ValueError(
            f"the code under {where} is {size >> 20} MiB, over the {BUNDLE_LIMIT >> 20} MiB bundle limit"
        )
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w", format=tarfile.USTAR_FORMAT) as tar:
        for name in sorted(files):
            data = pathlib.Path(files[name]).read_bytes()
            data = _definitions(data) if name == f"{MAIN}.py" else data
            info = tarfile.TarInfo(name)
            info.size, info.mode = len(data), 0o644
            tar.addfile(info, io.BytesIO(data))
    data = pa.compress(buf.getvalue(), codec="zstd", asbytes=True)
    digest = blake3.blake3(data).hexdigest()
    out = pathlib.Path(tempfile.gettempdir()) / "fieldgraph-bundles" / f"{digest}.tar.zst"
    if not out.exists():
        out.parent.mkdir(parents=True, exist_ok=True)
        (tmp := out.with_suffix(f".{os.getpid()}")).write_bytes(data)
        tmp.replace(out)
    return digest, out


_DEFINES = (ast.Import, ast.ImportFrom, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)


def _definitions(source: bytes) -> bytes:
    """A client script as its workers import it: its imports, functions and classes, and the
    assignments that call nothing or that kept code reads. Its actions (`fg.project`, `p.run`,
    `job.wait`) are blanked, keeping line numbers, so a worker never runs the script again."""
    body = ast.parse(source).body
    kept = [isinstance(n, _DEFINES) for n in body]
    targets = [_assigned(n) for n in body]
    pure = [bool(t) and not _calls(n) for n, t in zip(body, targets)]
    while True:
        read = set()
        for n, k in zip(body, kept):
            if k:
                read |= _names(n)
        more = [not k and (p or bool(t & read)) for k, p, t in zip(kept, pure, targets)]
        if not any(more):
            break
        kept = [k or m for k, m in zip(kept, more)]
    lines = source.decode().splitlines(keepends=True)
    for n, k in zip(body, kept):
        start = min([n.lineno, *(d.lineno for d in getattr(n, "decorator_list", []))])
        if not k:
            lines[start - 1 : n.end_lineno] = ["\n"] * (n.end_lineno - start + 1)
    return "".join(lines).encode()


def _assigned(n: ast.stmt) -> set[str]:
    """The names a value assignment binds; none for any other statement."""
    if not (isinstance(n, ast.Assign | ast.AnnAssign) and n.value is not None):
        return set()
    return {t.id for t in ast.walk(n) if isinstance(t, ast.Name) and isinstance(t.ctx, ast.Store)}


def _calls(n: ast.AST) -> bool:
    return any(isinstance(c, ast.Call) for c in ast.walk(n))


def _names(n: ast.AST) -> set[str]:
    return {x.id for x in ast.walk(n) if isinstance(x, ast.Name)}


def git_state() -> tuple[str | None, str | None]:
    """The working directory's Git commit, and a hash of what is uncommitted (diff against HEAD
    plus untracked files' names and contents; None when clean). Outside a repository: None, None."""

    def git(*args: str) -> bytes:
        return subprocess.run(["git", *args], capture_output=True, check=True).stdout

    try:
        commit = git("rev-parse", "HEAD").decode().strip()
        if not git("status", "--porcelain", "--untracked-files=all"):
            return commit, None
        h = blake3.blake3(git("diff", "HEAD", "--binary"))
        for name in sorted(git("ls-files", "-z", "--others", "--exclude-standard").split(b"\0")):
            if name and os.path.isfile(name):
                h.update(name + b"\0" + blake3.blake3(pathlib.Path(os.fsdecode(name)).read_bytes()).digest())
        return commit, h.hexdigest()
    except (OSError, subprocess.CalledProcessError):
        return None, None


def bundle_path() -> None:
    """Op modules import from the job's bundle (`FG_BUNDLE`: `<dir>/bundles/<hash>.tar.zst`, contracts
    §6), unpacked once into `<dir>/bundles/<hash>/` and put first on `sys.path`. Workers unpacking
    one hash at once each stage into `.<hash>.<pid>/` and rename it; a loser drops its copy."""
    blob = os.environ.get("FG_BUNDLE")
    if not blob:
        return
    out = blob.removesuffix(".tar.zst")
    if not os.path.isdir(out):
        stage = os.path.join(os.path.dirname(out), f".{os.path.basename(out)}.{os.getpid()}")
        try:
            with (
                pa.OSFile(blob) as f,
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
    if out not in sys.path:
        sys.path.insert(0, out)


def _member(member: tarfile.TarInfo, dest: str) -> tarfile.TarInfo:
    """A bundle holds regular files at relative paths; anything else is refused."""
    outside = os.path.isabs(member.name) or ".." in member.name.split("/")
    if outside or not (member.isfile() or member.isdir()):
        raise ValueError(f"bundle member {member.name!r} is outside the bundle or not a file")
    return tarfile.data_filter(member, dest)


def cell(path, blobs: dict | None) -> dict:
    """A blob cell; a blob read in untouched keeps its hash, name and location without being read."""
    if isinstance(path, Blob):
        return {"hash": path.hash, "name": path.blob_name, "at": path.pack}
    name = pathlib.Path(path).name or None
    if os.path.isdir(path):  # a canonical tar (K21), under its own hash
        path = tar_dir(pathlib.Path(path))
    digest = blake3.blake3(max_threads=blake3.blake3.AUTO).update_mmap(path)  # 3.7x a chunked read
    if blobs is not None:
        blobs[digest.hexdigest()] = pathlib.Path(path)
    return {"hash": digest.hexdigest(), "name": name, "at": None}
