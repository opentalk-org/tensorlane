"""Bindings between anonymous Arrow columns and typed Python leaf arguments."""

import base64
from dataclasses import fields, is_dataclass
from datetime import datetime
import importlib
import inspect
import json
import math
import os
from pathlib import Path
from typing import get_args, get_origin, get_type_hints

import pyarrow as pa

from ._blob import Blob, publish


PRIMITIVES = {
    "Int": pa.int64(), "Float": pa.float64(), "Str": pa.string(), "Bool": pa.bool_(),
    "Bytes": pa.binary(), "Blob": pa.binary(52), "Timestamp": pa.timestamp("us", tz="+00:00"),
}
ELEMENTS = {
    "f32": pa.float32(), "f64": pa.float64(), "i8": pa.int8(), "i16": pa.int16(),
    "i32": pa.int32(), "i64": pa.int64(), "u8": pa.uint8(),
}
TYPES = {int: "Int", float: "Float", str: "Str", bool: "Bool", bytes: "Bytes",
         datetime: "Timestamp", Path: "Blob"}


def optional(annotation):
    args = get_args(annotation)
    if type(None) in args:
        return next(t for t in args if t is not type(None))
    return annotation


def record_type(module, name):
    cls = getattr(module, name, None)
    if cls is None:
        cls = getattr(importlib.import_module("ops._types"), name)
    if not is_dataclass(cls):
        raise TypeError(f"expected generated dataclass {name}")
    return cls


def logical(annotation):
    if (inner := optional(annotation)) != annotation:
        return {"Nullable": logical(inner)}
    return TYPES[annotation]


def field(module, name, ty, key=False):
    meta = {b"tl.key": b"true"} if key else {}
    nullable = isinstance(ty, dict) and "Nullable" in ty
    if nullable:
        ty = ty["Nullable"]
    if isinstance(ty, str):
        dtype = PRIMITIVES[ty]
    elif "List" in ty:
        dtype = pa.list_(field(module, "item", ty["List"]))
    elif "Tensor" in ty:
        dims = ty["Tensor"]
        meta[b"tl.tensor"] = json.dumps(dims, separators=(",", ":")).encode()
        child = pa.field("item", ELEMENTS[dims[0]] if dims else pa.float64(), nullable=False)
        dtype = pa.list_(child, math.prod(map(int, dims[1:])) if dims else -1)
    else:
        cls = record_type(module, ty["Named"])
        meta[b"tl.record"] = cls.__name__.encode()
        dtype = pa.struct([field(module, n, logical(t)) for n, t in get_type_hints(cls).items()])
    return pa.field(name, dtype, nullable=nullable, metadata=meta or None)


def convert(sock, value, spec):
    dtype = spec.type
    if value is None:
        if spec.nullable:
            return None
        raise TypeError(f"non-nullable output {spec.name} received None")
    if pa.types.is_fixed_size_binary(dtype):
        return publish(sock, value)
    if pa.types.is_list(dtype) or pa.types.is_fixed_size_list(dtype):
        if not isinstance(value, list):
            raise TypeError(f"expected list in {spec.name}")
        if pa.types.is_fixed_size_list(dtype) and dtype.list_size != len(value):
            raise ValueError(f"wrong tensor size in {spec.name}")
        return [convert(sock, v, dtype.value_field) for v in value]
    if pa.types.is_struct(dtype):
        if not is_dataclass(value):
            raise TypeError(f"expected dataclass in {spec.name}")
        return {f.name: convert(sock, getattr(value, f.name), f) for f in dtype}
    if pa.types.is_integer(dtype):
        valid = type(value) is int
    elif pa.types.is_floating(dtype):
        valid = type(value) in (float, int)
    elif pa.types.is_timestamp(dtype):
        valid = isinstance(value, datetime)
    elif pa.types.is_boolean(dtype):
        valid = type(value) is bool
    elif pa.types.is_binary(dtype):
        valid = isinstance(value, bytes)
    else:
        valid = isinstance(value, str)
    if not valid:
        raise TypeError(f"expected {dtype} for output {spec.name}, got {type(value).__name__}")
    return value


class Output:
    def __init__(self, module, outputs, sock):
        self.sock = sock
        self.schemas = {
            port: pa.schema([field(module, f["name"], f["ty"], f.get("key")) for f in schema],
                            metadata={b"tl.port": port.encode()})
            for port, schema in outputs.items()
        }

    def encode(self, values):
        grouped = {}
        for result in values:
            if "" in self.schemas:
                grouped.setdefault("", []).append(result)
            elif isinstance(result, tuple) and len(result) == len(self.schemas):
                for i, part in enumerate(result):
                    grouped.setdefault(str(i), []).append(part)
            elif is_dataclass(result) and type(result).__name__ in self.schemas:
                grouped.setdefault(type(result).__name__, []).append(result)
            else:
                raise TypeError("output does not match declared ports")
        return [self.batch(self.schemas[p], items) for p, items in grouped.items()]

    def batch(self, schema, values):
        columns = [[] for _ in schema]
        for value in values:
            if is_dataclass(value):
                if [f.name for f in fields(value)] != schema.names:
                    raise TypeError("returned dataclass fields do not match output schema")
                row = [getattr(value, name) for name in schema.names]
            elif len(schema) == 1:
                row = [value]
            else:
                raise TypeError("expected dataclass output")
            for column, item, spec in zip(columns, row, schema, strict=True):
                column.append(convert(self.sock, item, spec))
        arrays = [pa.array(col, type=f.type) for col, f in zip(columns, schema, strict=True)]
        return pa.RecordBatch.from_arrays(arrays, schema=schema)


class Arguments:
    def __init__(self, module, batch, sock, temp):
        self.module, self.batch, self.sock, self.temp = module, batch, sock, temp
        self.slots = dict(zip(batch.schema.names, batch.columns, strict=True))
        self.lengths = json.loads((batch.schema.metadata or {}).get(b"tl.lengths", b"{}"))
        if any(type(n) is not int or n < 0 or n > batch.num_rows for n in self.lengths.values()):
            raise ValueError("invalid input stream length")

    def scalar(self, cell, annotation):
        if not cell.is_valid:
            return None
        ty = optional(annotation)
        if pa.types.is_fixed_size_binary(cell.type) and cell.type.byte_width == 52:
            return Blob(self.sock, cell.as_py(), self.temp)
        if pa.types.is_struct(cell.type) and is_dataclass(ty):
            hints = get_type_hints(ty)
            return ty(**{n: self.scalar(cell[n], t) for n, t in hints.items()})
        if pa.types.is_list(cell.type) and get_origin(ty) is list:
            inner = get_args(ty)[0]
            if is_dataclass(inner) or optional(inner) is Path:
                return [self.scalar(v, inner) for v in cell.values]
        return cell.as_py()

    def resolve(self, arg, index, annotation=None, slot=None):
        kind, payload = next(iter(arg.items()))
        ty = optional(annotation)
        if kind == "Slot":
            return self.scalar(self.slots[payload][index], ty)
        if kind == "Literal":
            value = json.loads(payload)
            if value is not None and ty is Path:
                return Path(value)
            if value is not None and ty is bytes:
                return base64.b64decode(value, validate=True)
            if value is not None and ty is datetime:
                return datetime.fromisoformat(value)
            return value
        if kind == "Secret":
            return os.environ["TL_SECRET_" + payload]
        if kind == "List":
            args = get_args(ty)
            return [self.resolve(x, index, args[0] if args else None) for x in payload]
        if kind == "Record":
            name, attrs = payload
            cls = record_type(self.module, name)
            hints = get_type_hints(cls)
            return cls(**{k: self.resolve(v, index, hints[k]) for k, v in attrs.items()})
        if kind == "Stream":
            inner, _ = payload
            args = get_args(ty)
            length = self.lengths.get(slot, self.batch.num_rows)
            return (self.resolve(inner, i, args[0] if args else None) for i in range(length))
        raise ValueError(f"unknown argument kind {kind}")

    def bind(self, fn, arguments):
        target = fn.__init__ if inspect.isclass(fn) else fn if inspect.isroutine(fn) else fn.__call__
        hints = get_type_hints(target)
        params = list(inspect.signature(fn).parameters)
        positional = sorted((int(k[4:]), v) for k, v in arguments.items() if k.startswith("pos:"))
        keywords = {k[3:]: v for k, v in arguments.items() if k.startswith("kw:")}
        if len(positional) + len(keywords) != len(arguments):
            raise ValueError("invalid argument slots")

        def invoke(index):
            args = [self.resolve(v, index, hints.get(params[i]), f"pos:{i}") for i, v in positional]
            kwargs = {k: self.resolve(v, index, hints.get(k), f"kw:{k}") for k, v in keywords.items()}
            return fn(*args, **kwargs)
        return invoke
