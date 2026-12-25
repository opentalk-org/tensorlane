"""Values as JSON carries them. NaN and infinities are text on the wire, and
so are integers beyond 2^53. The column's type restores them. Bytes are hex in
answers and base64 in edits."""

import base64
from collections.abc import Mapping
from dataclasses import dataclass, fields, is_dataclass
from datetime import date, datetime, time
import json
import math

WHOLE, FLOAT = {"Int64", "UInt64"}, {"Float16", "Float32", "Float64"}


@dataclass(frozen=True)
class FileRef:
    """A file a project stores apart from the row. `str(file)` is its address."""

    descriptor: bytes
    hash: str | None = None

    @classmethod
    def of(cls, file):
        return file if isinstance(file, cls) else cls(bytes.fromhex(str(file)))

    @property
    def length(self):
        return int.from_bytes(self.descriptor[44:52], "little")

    def __str__(self):
        return self.descriptor.hex()


def reader(kind):
    """How to restore one value of a type, None when JSON already has it."""
    if kind in ("Bytes", "File"):
        return bytes.fromhex if kind == "Bytes" else FileRef.of
    if not isinstance(kind, dict):
        return int if kind in WHOLE else float if kind in FLOAT else None
    if "List" in kind:
        item = reader(kind["List"])
        return item and (lambda values: [None if value is None else item(value) for value in values])
    if "Struct" not in kind:
        return None
    restore = restorer(kind["Struct"])
    if [field["name"] for field in kind["Struct"]] == ["inline", "descriptor"]:
        # One column may hold small files in the row and large ones apart.
        def either(value):
            restore([value])
            return value["inline"] if value["descriptor"] is None else value["descriptor"]
        return either
    return lambda value: restore([value])[0]


def restorer(columns):
    """A function that restores rows of these columns in place."""
    readers = [(column["name"], read) for column in columns if (read := reader(column["type"]))]

    def restore(rows):
        for row in rows:
            for name, read in readers:
                if row[name] is not None:
                    row[name] = read(row[name])
        return rows
    return restore


def plain(value):
    if isinstance(value, (bytes, bytearray, memoryview)):
        return base64.b64encode(value).decode()
    if isinstance(value, FileRef):
        return {"file": str(value)}
    if is_dataclass(value):
        return {field.name: getattr(value, field.name) for field in fields(value)}
    if isinstance(value, (date, datetime, time)):
        return value.isoformat()
    if hasattr(value, "tolist"):  # NumPy and Arrow values
        return value.tolist()
    raise TypeError(f"{type(value).__name__} is not a value Tensorlane takes")


def finite(value):
    if isinstance(value, float):
        return value if math.isfinite(value) else "NaN" if math.isnan(value) else "Infinity" if value > 0 else "-Infinity"
    if isinstance(value, Mapping):
        return {key: finite(one) for key, one in value.items()}
    if isinstance(value, (list, tuple)):
        return [finite(one) for one in value]
    return value if value is None or isinstance(value, (str, int)) else finite(plain(value))


def encode(value):
    """One row, argument or request as JSON."""
    try:
        return json.dumps(value, default=plain, allow_nan=False).encode()
    except ValueError:
        return json.dumps(finite(value)).encode()


def scalar(value):
    if value is None:
        return "Null"
    if isinstance(value, bool):
        return {"Bool": value}
    for kind, name in ((int, "Int"), (float, "Float"), (str, "Text")):
        if isinstance(value, kind):
            return {name: value}
    if isinstance(value, (date, datetime)):
        return {"Text": value.isoformat()}
    raise TypeError("a query parameter is text, a boolean, a date, None or a number")


def parameters(given=None):
    """`?` takes a sequence of values and `:name` a mapping."""
    named = isinstance(given, Mapping)
    return {"positional": [] if named else [scalar(value) for value in given or ()],
            "named": {name: scalar(value) for name, value in given.items()} if named else {}}
