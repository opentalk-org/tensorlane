"""Code bundles and git state for Fieldgraph runs."""

import contextlib
import dataclasses
import functools
import io
import os
import select
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import types
from collections.abc import Callable
from pathlib import Path

import blake3
import pyarrow as pa

from fieldgraph import walker

BUNDLE_LIMIT, MAIN = 64 << 20, "__fg_main__"
_BUNDLE_CACHE, _OPS_WALK, _GIT_CACHE = {}, {}, {}
_INOTIFY, _bundle = None, []
_GIT_CMDS = "rev-parse HEAD|status --porcelain=v1 -z --untracked-files=all|diff HEAD --binary|ls-files -z"


def _write_bundle(packed: bytes) -> Path:
    fd, out = tempfile.mkstemp(prefix="fg-bundle-", suffix=".tar.zst")
    with os.fdopen(fd, "wb") as f:
        f.write(packed)
    return Path(out)


def _bundle_entry(ops) -> tuple[tuple, str, bytes]:
    op_keys = tuple((o.entry, o.walk.code) for o in ops)
    if (walked := _OPS_WALK.get(op_keys)) is None:
        files, seen, todo = {}, set(), []
        for o in ops:
            todo += [sys.modules[m] for m in o.walk.modules if m in sys.modules]
        while todo:
            mod = todo.pop()
            path, name = getattr(mod, "__file__", None) or "", mod.__name__
            ok = name == "__main__" or path.endswith(".py")
            if name in seen or walker._kind(mod) != "project" or not ok:
                continue
            seen.add(name)
            if name != "__main__":
                sfx = "/__init__.py" if path.endswith("__init__.py") else ".py"
                files[name.replace(".", "/") + sfx] = path
            refs = {name.rpartition(".")[0], *(getattr(v, "__module__", None) for v in vars(mod).values())}
            todo += [v for v in vars(mod).values() if isinstance(v, types.ModuleType)]
            todo += [sys.modules[r] for r in refs if r and r in sys.modules]
        cwd = Path.cwd()
        if lock := next((d / "uv.lock" for d in (cwd, *cwd.parents) if (d / "uv.lock").is_file()), None):
            files["uv.lock"] = str(lock)
        walked = (files, _script(ops))
        if len(_OPS_WALK) >= 32:
            _OPS_WALK.clear()
        _OPS_WALK[op_keys] = walked
    files, script = walked
    meta = []
    for n, p in sorted(files.items()):
        st = os.stat(p)
        meta.append((n, p, st.st_mtime_ns, st.st_size))
    stamp = (tuple(meta), script)
    if (hit := _BUNDLE_CACHE.get(stamp)) is None:
        data = {name: Path(path).read_bytes() for name, path in files.items()}
        if script:
            data[f"{MAIN}.py"] = script
        if (size := sum(map(len, data.values()))) > BUNDLE_LIMIT:
            where = os.path.commonpath([os.path.dirname(f) for f in files.values()]) if files else os.getcwd()
            msg = (
                f"the code under {where} is {size >> 20} MiB, over the {BUNDLE_LIMIT >> 20} MiB bundle limit"
            )
            raise ValueError(msg)
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w", format=tarfile.USTAR_FORMAT) as tar:
            for name in sorted(data):
                (info := tarfile.TarInfo(name)).size, info.mode = len(data[name]), 0o644
                tar.addfile(info, io.BytesIO(data[name]))
        packed = pa.compress(buf.getvalue(), codec="zstd", asbytes=True)
        hit = (blake3.blake3(packed).hexdigest(), packed)
        if len(_BUNDLE_CACHE) >= 32:
            _BUNDLE_CACHE.clear()
        _BUNDLE_CACHE[stamp] = hit
    return stamp, hit[0], hit[1]


def bundle(ops) -> tuple[str, Path]:
    return (e := _bundle_entry(ops))[1], _write_bundle(e[2])


def _script(ops) -> bytes | None:
    """A client script as workers import it, never running it."""
    from fieldgraph.bind import Op

    main, names = vars(sys.modules["__main__"]), set()
    for o in ops:
        quals = [r.partition("=")[0] for r in o.walk.reaches] + [o.entry.partition("?")[0].replace(":", ".")]
        names |= {q.split(".")[1] for q in quals if q.startswith("__main__.") and "<" not in q}
    if not (names & main.keys()):
        return None
    records = (n for n, v in main.items() if isinstance(v, type) and dataclasses.is_dataclass(v))
    names |= {n for n in records if main[n].__module__ == "__main__"}
    shipped = {n: main[n].fn if isinstance(main[n], Op) else main[n] for n in sorted(names & main.keys())}
    return b"import cloudpickle\n\nglobals().update(cloudpickle.loads(%r))\n" % _dumps(shipped)


def _dumps(values) -> bytes:
    """Deterministic cloudpickle for `__main__` values and dynamic classes."""
    from cloudpickle import cloudpickle as cp

    ids, found = {}, []

    class Pickler(cp.Pickler):
        def reducer_override(self, obj):
            if isinstance(obj, functools._lru_cache_wrapper) and obj.__module__ == "__main__":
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


def _git_watch(dirs: list[str]) -> int | None:
    global _INOTIFY
    if sys.platform != "linux":
        return None
    if _INOTIFY is None:
        try:
            import ctypes

            libc = ctypes.CDLL("libc.so.6", use_errno=True)
            _INOTIFY = (libc.inotify_init1, libc.inotify_add_watch)
        except OSError:
            _INOTIFY = False
    if not _INOTIFY or (fd := _INOTIFY[0](0o2004000)) < 0:
        return None
    for d in dirs:
        if _INOTIFY[1](fd, os.fsencode(d), 0x00000FC6) < 0:
            os.close(fd)
            return None
    return fd


def _git_close(entry) -> None:
    if entry and entry[0] is not None:
        with contextlib.suppress(OSError):
            os.close(entry[0])


def _git_snap(paths: list[str]) -> tuple[list[tuple], int] | None:
    snap, newest = [], 0
    for p in paths:
        try:
            st = os.lstat(p)
        except OSError:
            return None
        snap.append((st.st_mtime_ns, st.st_ctime_ns, st.st_size, st.st_ino))
        newest = max(newest, st.st_mtime_ns)
    return snap, newest


def git_state() -> Callable[[], tuple[str | None, str | None]]:
    """Starts the git calls at once and returns what collects their answer: commit and dirty hash."""
    cwd = Path.cwd()
    if (root := next((d for d in (cwd, *cwd.parents) if (d / ".git").exists()), None)) is None:
        return lambda: (None, None)
    if (hit := _GIT_CACHE.get(root)) is not None:
        fd, paths, snap, newest, result = hit
        if fd is not None:
            if not select.select([fd], [], [], 0)[0]:
                return lambda: result
            _git_close(_GIT_CACHE.pop(root, None))
        elif time.time_ns() - newest > 50_000_000 and (cur := _git_snap(paths)) and cur[0] == snap:
            return lambda: result
    try:
        PIPE, DEV = subprocess.PIPE, subprocess.DEVNULL
        procs = [subprocess.Popen(["git", *c.split()], stdout=PIPE, stderr=DEV) for c in _GIT_CMDS.split("|")]
    except OSError:
        return lambda: (None, None)
    return lambda: _git_answer(root, procs)


def _git_answer(root: Path, procs: list[subprocess.Popen]) -> tuple[str | None, str | None]:
    commit, status, diff, tracked = (p.communicate()[0] for p in procs)
    if any(p.returncode for p in procs):
        return None, None
    others = [e[3:] for e in status.split(b"\0") if e.startswith(b"?? ")] if status else []
    dirty = None
    if status:
        h = blake3.blake3(diff)
        for name in sorted(others):
            if name and os.path.isfile(name):
                h.update(name + b"\0" + blake3.blake3(Path(os.fsdecode(name)).read_bytes()).digest())
        dirty = h.hexdigest()
    res, files = (commit.decode().strip(), dirty), [os.fsdecode(f) for f in tracked.split(b"\0") if f]
    if len(files) <= 2000:
        r = str(root)
        watch = [os.path.join(r, ".git", "HEAD"), os.path.join(r, ".git", "index")]
        with contextlib.suppress(OSError):
            head = (root / ".git" / "HEAD").read_text().strip()
            if head.startswith("ref: ") and (ref := root / ".git" / head[5:]).exists():
                watch.append(str(ref))
        all_files = [os.path.join(r, f) for f in files] + [
            os.path.abspath(os.fsdecode(n)) for n in others if n
        ]
        dirs = sorted({r, os.path.join(r, ".git"), *(os.path.dirname(p) for p in watch + all_files)})
        paths, fd = watch + dirs + all_files, _git_watch(dirs)
        snapped = ([], 0) if fd is not None else _git_snap(paths)
        if snapped is not None:
            for k in list(_GIT_CACHE) if len(_GIT_CACHE) >= 4 else ():
                _git_close(_GIT_CACHE.pop(k))
            _git_close(_GIT_CACHE.get(root))
            _GIT_CACHE[root] = (fd, paths, snapped[0], snapped[1], res)
        elif fd is not None:
            os.close(fd)
    return res


def use_bundle(blob: str | None) -> bool:
    """Puts a call's bundle first on `sys.path`, unpacked once into `<dir>/bundles/<hash>/`."""
    cur = getattr(sys.modules.get("fieldgraph.blob"), "_bundle", _bundle)
    out = blob and blob.removesuffix(".tar.zst")
    if not out or cur == [out]:
        return False
    if not os.path.isdir(out):
        stage = os.path.join(os.path.dirname(out), f".{os.path.basename(out)}.{os.getpid()}")
        try:
            os.makedirs(stage, exist_ok=True)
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
    for old in cur:
        sys.path.remove(old)
        inside = lambda m: (getattr(m, "__file__", None) or "").startswith(old + os.sep)  # noqa: B023
        for name in [n for n, m in sys.modules.items() if inside(m)]:
            del sys.modules[name]
    switched, cur[:] = bool(cur), [out]
    sys.path.insert(0, out)
    return switched


def _member(member: tarfile.TarInfo, dest: str) -> tarfile.TarInfo:
    outside = os.path.isabs(member.name) or ".." in member.name.split("/")
    if outside or not (member.isfile() or member.isdir()):
        raise ValueError(f"bundle member {member.name!r} is outside the bundle or not a file")
    return tarfile.data_filter(member, dest)
