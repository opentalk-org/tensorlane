"""Client for the Tensorlane CLI. Pipeline definitions live in .tlane files."""

import base64
from dataclasses import asdict, dataclass, is_dataclass
from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import tempfile


class TensorlaneError(RuntimeError):
    def __init__(self, status, detail):
        self.status = status
        try:
            self.result = json.loads(detail)
        except json.JSONDecodeError:
            self.result = None
        if isinstance(self.result, dict):
            message = self.result.get("error") or self.result.get("status")
            if self.result.get("timed_out"):
                message = "run wait timed out"
        else:
            message = detail
        super().__init__(message or f"tl exited with status {status}")


def _encode(obj):
    if is_dataclass(obj):
        return asdict(obj)
    if isinstance(obj, datetime):
        return obj.isoformat()
    if isinstance(obj, bytes):
        return base64.b64encode(obj).decode("ascii")
    raise TypeError(f"unsupported JSON value {type(obj).__name__}")


def _json(obj):
    return json.dumps(obj, default=_encode, allow_nan=False)


def _options(**options):
    args = []
    for name, value in options.items():
        name = "--" + name.rstrip("_").replace("_", "-")
        if value is True:
            args.append(name)
        elif value is not None and value is not False:
            args.extend((name, str(value)))
    return args


def _check(status, detail):
    if status:
        raise TensorlaneError(status, detail.strip())


@dataclass(frozen=True)
class Client:
    repo: Path
    table: str | None = None
    store: str | None = None
    branch: str | None = None
    binary: str = "tl"
    locked: bool = False

    def _command(self, *args):
        return [self.binary, *_options(store=self.store, branch=self.branch, locked=self.locked), *args]

    def _run(self, *args, stdin=None):
        proc = subprocess.run(self._command(*args, "--json"), cwd=self.repo, text=True, stdin=stdin,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
        _check(proc.returncode, proc.stdout if proc.stdout.strip() else proc.stderr)
        return json.loads(proc.stdout) if proc.stdout.strip() else None

    def _edit(self, action, rows):
        if not self.table:
            raise ValueError("edits require a file.tlane:table address")
        if isinstance(rows, dict) or is_dataclass(rows):
            rows = [rows]
        with tempfile.SpooledTemporaryFile(max_size=1 << 20, mode="w+t", encoding="utf-8") as src:
            for row in rows:
                src.write(_json(row) + "\n")
            src.seek(0)
            return self._run("edit", self.table, action, stdin=src)

    def actor(self, name):
        from ._rpc import Actor
        return Actor(self, name)

    def append(self, rows):
        return self._edit("append", rows)

    def upsert(self, rows):
        return self._edit("upsert", rows)

    def delete(self, rows):
        return self._edit("delete", rows)

    def _targets(self, target, rest):
        target = target or self.table
        if not target:
            raise ValueError("missing target")
        return [target, *rest]

    def plan(self, target=None, *targets, from_=None, cache=None):
        return self._run("plan", *self._targets(target, targets), *_options(from_=from_, cache=cache))

    def run(self, target=None, *targets, message=None, from_=None, plan=None, cache=None, detach=False):
        msg = ["-m", message] if message is not None else []
        return self._run("run", *self._targets(target, targets), *msg,
                         *_options(from_=from_, plan=plan, cache=cache, detach=detach))

    def iter_sql(self, query, params=None):
        args = ["sql", query, "--format", "ndjson"]
        if params is not None:
            args.extend(["--params", _json(params)])
        with tempfile.TemporaryFile(mode="w+t", encoding="utf-8") as err:
            with subprocess.Popen(self._command(*args), cwd=self.repo, stdout=subprocess.PIPE,
                                  stderr=err, text=True) as proc:
                try:
                    for line in proc.stdout:
                        yield json.loads(line)
                    status = proc.wait()
                    err.seek(0)
                    _check(status, err.read())
                finally:
                    if proc.poll() is None:
                        proc.terminate()

    def sql(self, query, params=None):
        return list(self.iter_sql(query, params))

    def status(self, run_id=None, *, errors=False, group_by=None, workers=False):
        args = [run_id] if run_id else []
        return self._run("status", *args, *_options(errors=errors, group_by=group_by, workers=workers))

    def wait(self, run_id=None, *, timeout=None):
        args = [run_id] if run_id else []
        return self._run("wait", *args, *_options(timeout=timeout))

    def cancel(self, run_id):
        return self._run("cancel", run_id)


def open(address=".", *, store=None, branch=None, binary=None, locked=False):
    """Connect to a local repository or bind a repo:file.tlane:table address."""
    address = os.fspath(address)
    parts = address.rsplit(":", 2)
    repo, table = address, None
    if len(parts) > 1 and parts[-2].endswith(".tlane"):
        repo = parts[0] if len(parts) == 3 else "."
        table = ":".join(parts[-2:])
        if not parts[-1] or Path(parts[-2]).is_absolute() or ".." in Path(parts[-2]).parts:
            raise ValueError("expected a repo-relative file.tlane:table")
    return Client(Path(repo).resolve(), table, store, branch, binary or os.environ.get("TL_BIN", "tl"), locked)


def append(address, rows):
    return open(address).append(rows)


def upsert(address, rows):
    return open(address).upsert(rows)


def delete(address, rows):
    return open(address).delete(rows)


def plan(*args, **kwargs):
    return open().plan(*args, **kwargs)


def run(*args, **kwargs):
    return open().run(*args, **kwargs)


def sql(*args, **kwargs):
    return open().sql(*args, **kwargs)


def status(*args, **kwargs):
    return open().status(*args, **kwargs)


def wait(*args, **kwargs):
    return open().wait(*args, **kwargs)


def cancel(run_id):
    return open().cancel(run_id)
