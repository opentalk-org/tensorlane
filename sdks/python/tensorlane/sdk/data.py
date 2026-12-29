"""Rows, tables and files of a project."""

from collections.abc import Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, is_dataclass
from io import BytesIO
import math
from pathlib import Path
from urllib.parse import quote
import urllib.request

from .._upload import snapshot
from .errors import ConnectionLost, DefinitionError, ExecutionError
from .values import FileRef, encode, parameters, restorer
from .wire import LOST, new_key

PART_BYTES = 7 << 20  # of rows, in one part of a hosted edit
UPLOAD_S = 60  # without any progress of an upload to storage


def name(text):
    return '"' + text.replace('"', '""') + '"'


def boundary(value):
    """The last value of a page in SQL, with its parameter, which holds no bytes, NaN or infinity."""
    if isinstance(value, float) and not math.isfinite(value):
        return "CAST(:tl_value AS DOUBLE)", str(value)
    if isinstance(value, bytes):
        return "decode(:tl_value, 'hex')", value.hex()
    if isinstance(value, (list, dict, FileRef)):
        raise TypeError("pages cannot follow the order of lists, records or files; sort by another column")
    return ":tl_value", value


def after_zero(key, past, negative):
    """What follows a page that ended on a zero. `=` holds between 0.0 and -0.0, but the order puts -0.0 first."""
    same, other = "<>" if negative else "><"
    crossing = f" OR 1e0 / {key} {other} 0" if past == other else ""
    return (f"({key} IS NULL OR (abs({key}) <> 0 AND {key} {past} 0)"
            f" OR (abs({key}) = 0 AND ((1e0 / {key} {same} 0 AND _pos > :tl_pos){crossing})))")


class Rows:
    """Rows of a query as dicts. Iterate to stream them, or collect with
    `all`. Reading again runs the query again."""

    def __init__(self, send):
        self._send, self.columns, self.snapshot = send, None, None

    def batches(self):
        restore = None
        for line in self._send(arrow=False).lines():
            if "Snapshot" in line:
                self.snapshot = line["Snapshot"]
            elif "Columns" in line:
                self.columns = line["Columns"]
                restore = restorer(self.columns)
            elif "Rows" in line:
                yield restore(line["Rows"])

    def __iter__(self):
        for batch in self.batches():
            yield from batch

    def all(self):
        return list(self)

    def first(self):
        return next(iter(self), None)

    def arrow(self):
        """A `pyarrow.Table`."""
        import pyarrow
        answer = self._send(arrow=True)
        try:
            table = pyarrow.ipc.open_stream(answer.response).read_all()
        except (pyarrow.ArrowInvalid, *LOST) as error:
            raise ConnectionLost("the answer was cut short", may_have_happened=False) from error
        finally:
            answer.close()
        return table


@dataclass
class Page:
    rows: list
    columns: list
    next: dict | None


class Table:
    def __init__(self, db, address):
        self._db, self.address = db, address

    def rows(self, where=None, params=None, *, sort=None, columns=None, after=None, limit=100, at=None):
        """One page. Pass its `next` as `after` for the following one. `sort` is a column, `-column` downward."""
        down = bool(sort) and sort.startswith("-")
        key = sort and name(sort[down:])
        conditions, given = [f"({where})"] if where else [], dict(params or {})
        if after:
            given["tl_pos"] = after["pos"]
            if not key:
                conditions.append("_pos > :tl_pos")
            elif after["value"] is None:
                conditions.append(f"({key} IS NULL AND _pos > :tl_pos)")
            else:
                past, value = "<" if down else ">", after["value"]
                if isinstance(value, float) and value == 0:
                    conditions.append(after_zero(key, past, math.copysign(1, value) < 0))
                else:
                    last, given["tl_value"] = boundary(value)
                    conditions.append(f"({key} IS NULL OR {key} {past} {last} OR ({key} = {last} AND _pos > :tl_pos))")
        statement = f"SELECT {', '.join(map(name, columns)) if columns else '*'}, _pos AS tl_pos" + (
            f", {key} AS tl_value" if key else "") + f" FROM {name(self.address)}"
        if conditions:
            statement += f" WHERE {' AND '.join(conditions)}"
        order = f"{key} {'DESC' if down else 'ASC'} NULLS LAST, " if key else ""
        found = self._db.sql(f"{statement} ORDER BY {order}_pos LIMIT {int(limit)}", given, at=at)
        rows = found.all()
        ends = [(row.pop("tl_pos"), row.pop("tl_value", None)) for row in rows]
        columns = [column for column in found.columns if column["name"] not in ("tl_pos", "tl_value")]
        return Page(rows, columns, {"pos": ends[-1][0], "value": ends[-1][1]} if ends and len(rows) == limit else None)

    def append(self, rows, **options):
        return self.edit("Append", rows, **options)

    def upsert(self, rows, **options):
        return self.edit("Upsert", rows, **options)

    def delete(self, keys, **options):
        return self.edit("Delete", keys, **options)

    def edit(self, action, rows, *, branch=None, coalesce_ms=None):
        """`{"commit", "rows"}`. `action` is `Append`, `Upsert`, `Delete`, `UpsertId` or `DeleteId`. Sent again after a lost answer, it still happens once."""
        path, _, table = self.address.rpartition(":")
        rows = [rows] if isinstance(rows, Mapping) or is_dataclass(rows) or not isinstance(rows, Iterable) else rows
        lines, key, wire = [encode(row) + b"\n" for row in rows], new_key(), self._db.wire
        request = {"path": path, "name": table, "branch": branch or self._db.at, "local_branch": None, "user_branch": None,
                   "action": action, "data_only": True, **({} if coalesce_ms is None else {"coalesce_ms": coalesce_ms})}
        request = encode(request) + b"\n"
        if wire.direct is None:  # only a first edit has to ask how this server takes rows
            self._db.permissions()
        if not wire.direct:
            answer = wire.all("Edit", request, b"".join(lines), key=key)
        else:
            try:
                answer = self._upload(request, lines, key)
            except ConnectionLost:
                answer = self._upload(request, lines, key)
        edited = answer[-1]["Edited"]
        return {"commit": edited["commit_id"], "rows": edited["rows"]}

    def _upload(self, request, lines, key):
        """Rows go to storage with a grant for each part, and only their receipts to the server."""
        wire, parts, size = self._db.wire, [[]], 0
        for line in lines:
            if size and size + len(line) > PART_BYTES:
                parts, size = [*parts, []], 0
            parts[-1].append(line)
            size += len(line)
        parts = [b"".join(part) for part in parts]
        answer = wire.all("Edit", request, encode({"Rows": len(parts[0])}), b"\n", key=key)
        for i, part in enumerate(parts):
            found = {kind: value for line in answer for kind, value in line.items()}
            if "Grants" not in found:  # this key was answered before, so nothing is uploaded again
                return answer
            puts, start = [], 0
            for grant in found["Grants"]:
                length = grant["len"]
                if not isinstance(length, int) or isinstance(length, bool) or not 0 <= length <= len(part) - start:
                    raise ExecutionError(f"a grant of {length!r} bytes does not fit the rows", code="Runtime")
                puts.append((grant, part[start:start + length]))
                start += length
            if start != len(part):
                raise ExecutionError("the grants are shorter than the rows", code="Runtime")
            with ThreadPoolExecutor(min(len(puts), 8) or 1) as pool:
                receipts = list(pool.map(put, puts))
            then = {"Rows": len(parts[i + 1])} if i + 1 < len(parts) else {"End": len(lines)}
            answer = wire.all("Continue", *(encode(step) + b"\n" for step in (found["Continue"], receipts, then)))
        return answer

    def trace(self, row, column=None, *, at=None):
        """The rows and code that made a value. `row` is its position, `_pos` in SQL."""
        branch, commit = self._db._pinned(at)
        statement = f"SELECT _pos{f', {name(column)}' if column else ''} FROM {name(self.address)} LIMIT 0"
        read = {"commit": commit, "live": False, "block": 0, "position": row, "trace": True,
                **({"trace_column": column} if column else {})}
        query = {"statement": statement, "parameters": parameters()}
        return self._db.one("Inspect", "Snapshot", {"branch": branch, "query": query, "read": read})

    def watch(self, since=None, *, branch=None):
        """Each change of the table's rows after the commit `since`, or else from its first one on."""
        branch = branch or self._db.at
        for reply in self._db._follow(lambda position: {"Subscribe": {"branch": branch, "table": self.address, "since": position}}, since):
            yield reply["Delta"]


def put(part):
    grant, data = part
    headers = {"Content-Type": "application/octet-stream", **grant["headers"]}
    try:
        with urllib.request.urlopen(urllib.request.Request(grant["url"], data, headers, method="PUT"), timeout=UPLOAD_S) as answer:
            return [answer.headers["ETag"], None]
    except urllib.error.HTTPError as error:
        raise ExecutionError(f"storage refused the rows: HTTP {error.code}", code="Runtime") from None
    except OSError as error:
        raise ConnectionLost("storage did not answer", may_have_happened=False) from error


class Files:
    """Files that rows refer to."""

    def __init__(self, db):
        self._db = db

    def put(self, data, *, ttl_s=None):
        """Upload bytes, the path of a file or folder, an open file or an iterable of bytes. The result goes into a row."""
        if isinstance(data, Path):
            taken = BytesIO()
            snapshot(data, taken)
            data = taken.getbuffer()
        elif hasattr(data, "read"):
            data = data.read()
        elif not isinstance(data, (bytes, bytearray, memoryview)):
            data = b"".join(data)
        request = {"length": len(data), **({} if ttl_s is None else {"ttl_s": ttl_s})}
        (line,) = self._db.wire.all("BlobPut", encode(request) + b"\n", data, key=new_key())
        return FileRef(bytes(line["Blob"]["descriptor"]), line["Blob"]["hash"])

    def _sign(self, file, ttl_s):
        signed = self._db.one("BlobSign", "SignedMedia", {"descriptor": list(FileRef.of(file).descriptor), "ttl_s": ttl_s})
        place = self._db.wire.where()
        return place, f"{place.base}/v1/{quote(place.project, safe='')}/File/{signed['ticket']}", signed["length"]

    def url(self, file, *, ttl_s=600):
        """A link for `<audio>`, `<img>` or `<video>` that opens this one file for a while."""
        if self._db.wire.where().path is None:
            raise DefinitionError("a unix: address has no links that a page could open; send the bytes of files.read")
        place, route, _ = self._sign(file, ttl_s)
        return f"{place.path.scheme}://{place.path.netloc}{route}"

    def read(self, file, range=None):
        """Its bytes, or those of `range`, a pair `(start, end)`."""
        start, end = range or (0, None)
        if isinstance(file, (bytes, bytearray, memoryview)):
            return bytes(file[start:end])
        _, route, length = self._sign(file, 600)
        end, parts = length if end is None else min(end, length), []
        while start < end:
            part = self._db.wire.get(route, start, end)
            if not part:
                raise ConnectionLost("the file was cut short", may_have_happened=False)
            parts.append(part)
            start += len(part)
        return b"".join(parts)
