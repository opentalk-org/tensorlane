"""Values represented exactly in actor calls and snapshots. No leaf imports."""

from dataclasses import fields, is_dataclass
import json
from math import isfinite
import sys

_RECORDS = "\0tensorlane.records.v1"


def _check(value, seen, subject, records, schema, path=()):
    ty = type(value)
    if ty in (str, int, bool, type(None)) or (ty is float and isfinite(value)):
        return
    if id(value) in seen:
        raise TypeError(f"{subject} cannot alias mutable values")
    seen.add(id(value))
    if ty is list:
        children = enumerate(value)
    elif ty is dict and all(type(key) is str for key in value):
        children = value.items()
    elif schema is not None and ty is set and all(type(key) is str for key in value):
        schema.append((path, set))
        return
    elif records and is_dataclass(value) and not isinstance(value, type):
        if schema is not None:
            if (any(layer.__dict__.get("__slots__") for layer in ty.__mro__)
                    or list(vars(value)) != [f.name for f in fields(value)]):
                raise TypeError("actor records with custom state require a state codec")
            schema.append((path, ty))
            _check(vars(value), seen, subject, records, schema, path)
            return
        children = _record(value).items()
    else:
        raise TypeError(f"expected lossless JSON {subject}")
    for key, child in children:
        _check(child, seen, subject, records, schema, (*path, key) if schema is not None else ())


def _record(value):
    if type(value) is set:
        return sorted(value)
    return {field.name: getattr(value, field.name) for field in fields(value)}


def encode(value, subject, *, records=False, actor=None):
    schema = [] if actor else None
    _check(value, set(), subject, records, schema)
    if schema or (actor is not None and _RECORDS in value):
        classes = _classes(actor)
        layout = []
        for path, ty in schema:
            key = ty.__module__, ty.__name__
            if classes.get(key) is not ty:
                raise TypeError("actor record must be defined or imported by the actor module")
            layout.append((path, *key))
        value = {_RECORDS: [value, layout]}
    return json.dumps(value, separators=(",", ":"), allow_nan=False,
                      default=_record if records else None).encode()


def _classes(actor):
    # Snapshot names never trigger imports or constructor calls.
    classes = {(ty.__module__, ty.__name__): ty
               for ty in vars(sys.modules[actor.__module__]).values()
               if isinstance(ty, type) and is_dataclass(ty)}
    classes["builtins", "set"] = set
    return classes


def decode(actor, snapshot):
    data = json.loads(snapshot)
    if _RECORDS not in data:
        return data
    values, schema = data[_RECORDS]
    classes = _classes(actor)
    # Inner records precede their containers during reconstruction.
    for path, module, name in reversed(schema):
        parent = values
        for key in path[:-1]:
            parent = parent[key]
        ty = classes[module, name]
        if ty is set:
            record = set(parent[path[-1]])
        else:
            record = object.__new__(ty)
            vars(record).update(parent[path[-1]])
        parent[path[-1]] = record
    return values
