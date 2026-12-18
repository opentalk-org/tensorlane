"""Values represented exactly in actor calls and snapshots. No leaf imports."""

from dataclasses import fields, is_dataclass
import json
from math import isfinite


def _check(value, seen, subject, records):
    ty = type(value)
    if ty in (str, int, bool, type(None)) or (ty is float and isfinite(value)):
        return
    if id(value) in seen:
        raise TypeError(f"{subject} cannot alias mutable values")
    seen.add(id(value))
    if ty is list:
        children = value
    elif ty is dict and all(type(key) is str for key in value):
        children = value.values()
    elif records and is_dataclass(value) and not isinstance(value, type):
        children = (getattr(value, field.name) for field in fields(value))
    else:
        raise TypeError(f"expected lossless JSON {subject}")
    for child in children:
        _check(child, seen, subject, records)


def _record(value):
    return {field.name: getattr(value, field.name) for field in fields(value)}


def encode(value, subject, *, records=False):
    _check(value, set(), subject, records)
    return json.dumps(value, separators=(",", ":"), allow_nan=False,
                      default=_record if records else None).encode()
