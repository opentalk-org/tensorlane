"""Blobs: a `Path` that keeps its content hash and reads lazily, in workers and the client.

`open()` and `read_bytes()` read through ranged fetches with a 256 KiB read-ahead; `os.fspath`
(what libraries open) first fills the local file once, under the call's TMPDIR (the client's
cache). A blob returned untouched keeps its hash and pack location, so it is never read or
uploaded again; a path derived from it is a plain Path. A directory is a canonical tar (K21)
whose first member is `./`, which `os.fspath` unpacks, so `blob / "a.txt"` reads a member.
"""

import dataclasses
import functools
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
MAX_AHEAD = 2 << 20
BUNDLE_LIMIT = 64 << 20  # source and lockfile bytes; more is data that belongs in a table or blob
MAIN = "__fg_main__"  # a client's `__main__` script, as the bundle holds it
_Base = type(pathlib.Path())

Fetch = Callable[[str, bytes | None, int, int], tuple[bytes, int]]  # (hash, at, start, end) → data, len
_PACK_FDS: dict[str, int] = {}  # worker-local LRU of open immutable local pack files


def _pack_read(at: bytes, start: int, end: int) -> bytes | None:
    pack_dir = os.environ.get("FG_PACK_DIR")
    if not pack_dir:
        return None
    pack, off, size = (
        int.from_bytes(at[:4], "little"),
        int.from_bytes(at[4:10], "little"),
        int.from_bytes(at[10:16], "little"),
    )
    lo, hi = min(start, size), min(end, size)
    if lo >= hi:
        return b""
    key = f"{pack_dir}/p{pack}.pack"
    if (fd := _PACK_FDS.get(key)) is None:
        try:
            fd = os.open(key, os.O_RDONLY)
        except OSError:
            return None
        if len(_PACK_FDS) >= 32:
            os.close(_PACK_FDS.pop(next(iter(_PACK_FDS))))
        _PACK_FDS[key] = fd
    return os.pread(fd, hi - lo, off + lo)


class _Raw(io.RawIOBase):
    def __init__(self, blob: "Blob"):
        self.blob, self.pos = blob, 0
        self.buf, self.buf_at, self.window = b"", 0, READ_AHEAD

    readable = seekable = lambda self: True

    def readinto(self, b) -> int:
        size = self.blob.size
        if size is not None and self.pos >= size:
            return 0
        end = self.buf_at + len(self.buf)
        if not (self.buf_at <= self.pos < end):
            seq = bool(self.buf) and self.pos == end
            self.window = min(self.window * 2, MAX_AHEAD) if seq else READ_AHEAD
            want = max(len(b), self.window)
            self.buf_at = self.pos
            self.buf = self.blob._read(self.pos, self.pos + want)
            if not self.buf:
                return 0
        off = self.pos - self.buf_at
        take = min(len(b), len(self.buf) - off)
        b[:take] = self.buf[off : off + take]
        self.pos += take
        return take

    def seek(self, off: int, whence: int = 0) -> int:
        self.pos = [off, self.pos + off, (self.blob.size or 0) + off][whence]
        if not (self.buf_at <= self.pos < self.buf_at + len(self.buf)):
            self.window = READ_AHEAD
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
        if self.pack is not None and (local := _pack_read(self.pack, start, end)) is not None:
            return local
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
            part, head, pos = f"{path}.{os.getpid()}.part", b"", 0
            with open(part, "wb") as dst:
                while self.size is None or pos < self.size:
                    chunk = self._read(pos, pos + MAX_AHEAD)
                    if not chunk:
                        break
                    if not head:
                        head = chunk[:512]
                    dst.write(chunk)
                    pos += len(chunk)
            if _is_dir_tar(head):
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


def _is_dir_tar(head: bytes) -> bool:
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
    fd, out = tempfile.mkstemp(prefix="fg-bundle-", suffix=".tar.zst")
    with os.fdopen(fd, "wb") as f:
        f.write(packed)
    return blake3.blake3(packed).hexdigest(), pathlib.Path(out)


def _script(ops) -> bytes | None:
    """A client script as workers import it, never running it: the `__main__` names the ops reach
    (not a function holding a nested one, which ships pickled) and its dataclasses, as one `_dumps`."""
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
    return b"import cloudpickle\n\nglobals().update(cloudpickle.loads(%r))\n" % _dumps(shipped)


def _dumps(values) -> bytes:
    """A cloudpickle, the same bytes for the same values (a rerun uploads nothing): a class by value
    is tracked by its own pickle's digest, the same id in every pickle, so a worker loads it once."""
    from cloudpickle import cloudpickle as cp

    ids, found = {}, []

    class Pickler(cp.Pickler):
        def reducer_override(self, obj):
            if isinstance(obj, functools._lru_cache_wrapper) and obj.__module__ == "__main__":
                # by name a worker's `__main__` lacks it: `lru_cache`'s decorator (by value) wraps it there
                return functools.lru_cache(**obj.cache_parameters()), (obj.__wrapped__,)
            if isinstance(obj, type) and not cp._should_pickle_by_reference(obj):
                cp._DYNAMIC_CLASS_TRACKER_BY_CLASS[obj] = ids.get(obj, obj.__qualname__)
                found.append(obj)
            return super().reducer_override(obj)

    def dump(v) -> bytes:
        Pickler(out := io.BytesIO()).dump(v)
        return out.getvalue()

    data = dump(values)
    ids.update({c: blake3.blake3(dump(c)).hexdigest()[:32] for c in dict.fromkeys(found)})
    return dump(values) if found else data


def git_state() -> Callable[[], tuple[str | None, str | None]]:
    """Starts the four git calls at once and returns what collects their answer: the working
    directory's Git commit, and a hash of what is uncommitted (diff against HEAD plus untracked
    files' names and contents; None when clean). Outside a repository: None, None. A run builds
    its graph and bundle while they run."""
    calls = ["rev-parse HEAD", "status --porcelain --untracked-files=all", "diff HEAD --binary"]
    calls.append("ls-files -z --others --exclude-standard")
    try:
        procs = [
            subprocess.Popen(["git", *c.split()], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
            for c in calls
        ]
    except OSError:
        return lambda: (None, None)
    return lambda: _git_answer(procs)


def _git_answer(procs: list[subprocess.Popen]) -> tuple[str | None, str | None]:
    commit, status, diff, others = (p.communicate()[0] for p in procs)
    if any(p.returncode for p in procs):
        return None, None
    if not status:
        return commit.decode().strip(), None
    h = blake3.blake3(diff)
    for name in sorted(others.split(b"\0")):
        if name and os.path.isfile(name):
            h.update(name + b"\0" + blake3.blake3(pathlib.Path(os.fsdecode(name)).read_bytes()).digest())
    return commit.decode().strip(), h.hexdigest()


_bundle: list[str] = []  # the unpacked bundle directory on `sys.path`, if any


def use_bundle(blob: str | None) -> bool:
    """Puts a call's bundle (`Call.bundle`, contracts §6) first on `sys.path`, unpacked once into
    `<dir>/bundles/<hash>/` (staged in `.<hash>.<pid>/` and renamed; a racing loser drops its copy).
    A pooled worker that served another bundle drops that one's modules first; returns whether it did."""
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
