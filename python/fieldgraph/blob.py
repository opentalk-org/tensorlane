"""Blobs: a `Path` that keeps its content hash and reads lazily, in workers and the client.

`open()` and `read_bytes()` read through ranged fetches with a 256 KiB read-ahead; `os.fspath`
(what libraries open) first fills the local file once, under the call's TMPDIR (the client's
cache). A blob returned untouched keeps its hash and pack location, so it is never read or
uploaded again; a path derived from it is a plain Path. A directory is a canonical tar (K21)
whose first member is `./`, which `os.fspath` unpacks, so `blob / "a.txt"` reads a member.
"""

import dataclasses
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

    readable = seekable = lambda self: True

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
    """The job's code as one canonical tar.zst (K21) and its BLAKE3 hex: the project modules the
    ops reached and those they import, their packages' `__init__.py`, the nearest `uv.lock`, at
    module paths, and the client script's part (`_script`) as `__fg_main__.py`. The temporary file
    is the caller's to delete; over `BUNDLE_LIMIT` it fails naming the directory."""
    files, seen, todo = {}, set(), []
    for o in ops:
        todo += [sys.modules[m] for m in o.walk.modules if m in sys.modules]
    while todo:
        mod = todo.pop()
        path, name = getattr(mod, "__file__", None) or "", mod.__name__
        if name in seen or walker._kind(mod) != "project" or not (name == "__main__" or path.endswith(".py")):
            continue
        seen.add(name)
        if name != "__main__":  # the script ships as values (`_script`); what it imports, as files
            files[name.replace(".", "/") + ("/__init__.py" if path.endswith("__init__.py") else ".py")] = path
        refs = {name.rpartition(".")[0], *(getattr(v, "__module__", None) for v in vars(mod).values())}
        todo += [v for v in vars(mod).values() if isinstance(v, types.ModuleType)]
        todo += [sys.modules[r] for r in refs if r and r in sys.modules]
    cwd = pathlib.Path.cwd()
    lock = next((d / "uv.lock" for d in [cwd, *cwd.parents] if (d / "uv.lock").is_file()), None)
    files.update({"uv.lock": str(lock)} if lock else {})
    data = {name: pathlib.Path(path).read_bytes() for name, path in files.items()}
    data.update({f"{MAIN}.py": script} if (script := _script(ops)) else {})
    if (size := sum(map(len, data.values()))) > BUNDLE_LIMIT:
        where = os.path.commonpath([os.path.dirname(f) for f in files.values()]) if files else os.getcwd()
        raise ValueError(
            f"the code under {where} is {size >> 20} MiB, over the {BUNDLE_LIMIT >> 20} MiB bundle limit"
        )
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w", format=tarfile.USTAR_FORMAT) as tar:
        for name in sorted(data):
            info = tarfile.TarInfo(name)
            info.size, info.mode = len(data[name]), 0o644
            tar.addfile(info, io.BytesIO(data[name]))
    packed = pa.compress(buf.getvalue(), codec="zstd", asbytes=True)
    digest = blake3.blake3(packed).hexdigest()
    fd, out = tempfile.mkstemp(prefix="fg-bundle-", suffix=".tar.zst")
    with os.fdopen(fd, "wb") as f:
        f.write(packed)
    return digest, pathlib.Path(out)


def _script(ops) -> bytes | None:
    """A client script as workers import it, never running it: the `__main__` names the ops reach
    (not a function holding a nested one, which ships pickled) and the script's dataclasses, with
    the globals they read, as one cloudpickle taken now; what cannot be pickled fails here."""
    import cloudpickle

    from fieldgraph.bind import Op

    main, names = vars(sys.modules["__main__"]), set()
    for o in ops:
        quals = [r.partition("=")[0] for r in o.walk.reaches] + [o.entry.partition("?")[0].replace(":", ".")]
        names |= {q.split(".")[1] for q in quals if q.startswith("__main__.") and "<" not in q}
    if not names & main.keys():
        return None
    records = (n for n, v in main.items() if isinstance(v, type) and dataclasses.is_dataclass(v))
    names |= {n for n in records if main[n].__module__ == "__main__"}
    shipped = {n: main[n].fn if isinstance(main[n], Op) else main[n] for n in sorted(names & main.keys())}
    try:
        pickled = cloudpickle.dumps(shipped)
    except Exception as e:  # noqa: BLE001 (any pickling failure: name the global that fails)
        bad = (_unpicklable(v, cloudpickle.dumps) for v in shipped.values())
        raise TypeError(
            f"{next(filter(None, bad), 'a value the ops read')} cannot be pickled to ship it to workers "
            f"({type(e).__name__}: {e}); make it in the op or a class op's __init__, or pass it by argument"
        ) from None
    return b"import cloudpickle\n\nglobals().update(cloudpickle.loads(" + repr(pickled).encode() + b"))\n"


def _unpicklable(fn, dumps) -> str | None:
    """The global function `fn` reads that `dumps` cannot pickle, if any."""
    for g in getattr(getattr(fn, "__code__", None), "co_names", ()):
        try:
            dumps(fn.__globals__.get(g))
        except Exception:  # noqa: BLE001
            return f"{fn.__qualname__!r} reads {g!r}, which"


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


_bundle: list[str] = []  # the unpacked bundle directory on `sys.path`, if any


def use_bundle(blob: str | None) -> bool:
    """Puts a call's bundle (`Call.bundle`, contracts §6) first on `sys.path`, unpacked once into
    `<dir>/bundles/<hash>/` (staged in `.<hash>.<pid>/` and renamed; a racing loser drops its copy).
    A pooled worker that served another bundle drops that one's modules first; returns whether it
    did."""
    out = blob and blob.removesuffix(".tar.zst")
    if not out or _bundle == [out]:
        return False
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
    for old in _bundle:
        sys.path.remove(old)
        inside = lambda m: (getattr(m, "__file__", None) or "").startswith(old + os.sep)  # noqa: B023
        for name in [n for n, m in sys.modules.items() if inside(m)]:
            del sys.modules[name]
    switched, _bundle[:] = bool(_bundle), [out]
    sys.path.insert(0, out)
    return switched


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
