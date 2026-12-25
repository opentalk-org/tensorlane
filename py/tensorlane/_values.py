"""Bindings between anonymous Arrow columns and typed Python leaf arguments."""

import base64
from dataclasses import is_dataclass
from datetime import datetime
from functools import partial
import importlib
import inspect
import json
import math
import os
import struct
from pathlib import Path
from typing import get_args, get_origin, get_type_hints

import pyarrow as pa
from tensorlane_native import Call, Inputs, Output

from . import Tensor
from ._blob import Blob, publish
from ._invocation import Selection
from ._transport import receive_batch, send


PRIMITIVES = {
    "Int": pa.int64(), "Float": pa.float64(), "Str": pa.string(), "Bool": pa.bool_(),
    "Bytes": pa.binary(), "Blob": pa.binary(52), "Timestamp": pa.timestamp("us", tz="+00:00"),
}
ELEMENTS = {
    "bool": pa.bool_(), "f16": pa.float16(),
    "f32": pa.float32(), "f64": pa.float64(), "i8": pa.int8(), "i16": pa.int16(),
    "i32": pa.int32(), "i64": pa.int64(), "u8": pa.uint8(),
    "u16": pa.uint16(), "u32": pa.uint32(), "u64": pa.uint64(),
}
TENSOR_ELEMENTS = {name: float if name.startswith("f") else int for name in ELEMENTS if name != "bool"}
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


def fields(module, schema):
    return [field(module, f["name"], f["ty"], f.get("key")) for f in schema]


def field(module, name, ty, key=False):
    meta = {b"tl.key": b"true"} if key else {}
    nullable = isinstance(ty, dict) and "Nullable" in ty
    if nullable:
        ty = ty["Nullable"]
    if isinstance(ty, str):
        dtype = PRIMITIVES[ty]
    elif "List" in ty:
        dtype = pa.list_(field(module, "item", ty["List"]))
    elif "Record" in ty:
        dtype = pa.struct(fields(module, ty["Record"][1]))
    elif "Tensor" in ty:
        dims = ty["Tensor"]
        meta[b"tl.tensor"] = json.dumps(dims, separators=(",", ":")).encode()
        child = pa.field("item", ELEMENTS[dims[0]] if dims else pa.float64(), nullable=False)
        if len(dims) == 1:
            axis = pa.field("item", pa.uint64(), nullable=False)
            dtype = pa.struct([pa.field("shape", pa.list_(axis), nullable=False),
                               pa.field("values", pa.list_(child), nullable=False)])
        else:
            dtype = pa.list_(child, math.prod(map(int, dims[1:])) if dims else -1)
    else:
        cls = record_type(module, ty["Named"])
        meta[b"tl.record"] = cls.__name__.encode()
        dtype = pa.struct([field(module, n, logical(t)) for n, t in get_type_hints(cls).items()])
    return pa.field(name, dtype, nullable=nullable, metadata=meta or None)


def output_plan(module, outputs, sock, keys, identity):
    schemas = {
        port: pa.schema(fields(module, schema), metadata={b"tl.port": port.encode()})
        for port, schema in outputs.items()
    }
    return Output(schemas, keys, identity, partial(publish, sock))



def read_bytes(value):
    """A `bytes` cell: inline bytes as-is, a stored value read through its handle."""
    return value.read_bytes() if isinstance(value, Blob) else value


def as_blob(sock, temp, value):
    """A `Path` cell: a stored handle as-is, inline bytes wrapped as a blob."""
    return value if isinstance(value, Blob) else Blob(sock, value, temp=temp, inline=True)

class _Broadcast(list):
    """The same collection is passed to every invocation in this dispatch."""

    def _readonly(self, *args, **kwargs):
        raise TypeError("broadcast input is read-only")

    __setitem__ = __delitem__ = __iadd__ = __imul__ = _readonly
    append = clear = extend = insert = pop = remove = reverse = sort = _readonly

    def __reduce__(self):
        # Copies belong to whoever makes them, also when a result holds this.
        return list, (list(self),)


class Arguments:
    before_pull = None

    def __init__(self, module, batch, sock, temp):
        self.module, self.batch, self.sock, self.temp = module, batch, sock, temp
        self.data = Inputs(batch, partial(Blob, sock, temp=temp))
        self.projections = {}
        self.broadcasts = {}
        self.tensors = {}
        meta = batch.schema.metadata or {}
        self.lengths = json.loads(meta.get(b"tl.lengths", b"{}"))
        self.latest = json.loads(meta.get(b"tl.latest", b"{}"))
        self.more = set(json.loads(meta.get(b"tl.more", b"[]")))
        self.positions = {name: [0, False] for name in self.more} if b"tl.replay" in meta else {}
        self.completed = {}
        if any(type(n) is not int or n < 0 or n > batch.num_rows for n in self.lengths.values()):
            raise ValueError("invalid input stream length")

        for domain, selections in self.latest.items():
            n = self.lengths.get(domain, batch.num_rows)
            if any(type(i) is not int or not 0 <= i < n for i in selections):
                raise ValueError("invalid latest selection")

    def validate_samples(self, count):
        if any(len(indices) != count for indices in self.latest.values()):
            raise ValueError("expected one latest selection per invocation")

    def validate_inputs(self, spec):
        incremental = set()
        for slot, arg in spec["args"].items():
            if "Input" not in arg:
                continue
            source = arg["Input"]
            mode, domain = source["delivery"], source["domain"]
            if mode == "Latest" and not self.length(domain, slot):
                raise ValueError("missing or invalid Latest input")
            scope = spec["scope"]
            rank = "Ranks" in scope and b"tl.single_rank" in (self.batch.schema.metadata or {})
            if mode == "Iterator" and (scope == "Global" or "Keyed" in scope or rank):
                incremental.add(slot)
            if mode in ("Iterator", "List") and slot not in self.more:
                self.completed[domain] = self.length(domain, slot)
        if self.more - incremental:
            raise ValueError("only global iterator inputs, keyed or single-rank iterators can request more frames")

    def consumed(self, slot, rows):
        position = self.positions[slot]
        for value in rows:
            position[0] += 1
            yield value
        position[1] = True

    def pages(self, slot, source, element, initial):
        """Pull one projection at a time so independent cursors never block one another."""
        yield from initial
        domain, inner = source["domain"], source["value"]
        total = self.length(domain, slot)
        more = True
        while more:
            if self.before_pull:
                self.before_pull()
            send(self.sock, b"I", slot.encode())
            batch, _ = receive_batch(self.sock)
            page = Arguments(self.module, batch, self.sock, self.temp)
            if page.more - {slot}:
                raise ValueError("unexpected continuation slot")
            more = bool(page.more)
            n = page.length(domain, slot)
            total += n
            yield from page.projection(inner, element).rows(range(n))
        if self.completed.setdefault(domain, total) != total:
            raise ValueError("misaligned input columns")

    def batches(self, count, width):
        # A sampled argument is scalar in Python. Never combine rows that
        # selected different versions into the same physical call.
        for start in range(0, count, width):
            end = min(start + width, count)
            if self.latest:
                for i in range(start + 1, end):
                    if any(rows[i] != rows[start] for rows in self.latest.values()):
                        yield range(start, i)
                        start = i
            yield range(start, end)

    def projection(self, projection, annotation):
        def stored(dtype):
            """Whether an Arrow type holds 52-byte stored-value descriptors."""
            if pa.types.is_fixed_size_binary(dtype):
                return dtype.byte_width == 52
            if pa.types.is_list(dtype) or pa.types.is_large_list(dtype):
                return stored(dtype.value_type)
            if pa.types.is_struct(dtype):
                return any(stored(dtype.field(i).type) for i in range(dtype.num_fields))
            return False

        def nested(ty, slot):
            ty = optional(ty)
            if get_origin(ty) is list:
                ty = optional(get_args(ty)[0])
            if ty is bytes:
                # A byte value above the inline limit arrives as a stored handle;
                # read it only when user code receives it.
                return read_bytes if stored(self.batch.schema.field(slot).type) else None
            if ty is float:
                dtype = self.batch.schema.field(slot).type
                if pa.types.is_list(dtype) or pa.types.is_large_list(dtype):
                    dtype = dtype.value_type
                return float if pa.types.is_int64(dtype) else None
            if ty is Path:
                return partial(as_blob, self.sock, self.temp)
            if not is_dataclass(ty):
                return None
            if ty is Tensor:
                field = self.batch.schema.field(slot)
                if pa.types.is_list(field.type):
                    field = field.type.value_field
                if pa.types.is_fixed_size_list(field.type):
                    dims = (json.loads(field.metadata[b"tl.tensor"]) if b"tl.tensor" in field.metadata
                            else json.loads(field.metadata[b"tensorlane.type"])["Tensor"])
                    axes = tuple(map(int, dims[1:]))
                    return lambda values: Tensor(list(axes), values)
                return ty
            hints = get_type_hints(ty)
            paths = [k for k, t in hints.items() if optional(t) is Path]
            raw = [k for k, t in hints.items() if optional(t) is bytes]
            raws = [k for k, t in hints.items()
                    if get_origin(optional(t)) is list and optional(get_args(optional(t))[0]) is bytes]
            if not paths and not raw and not raws:
                return ty

            def record(**fields):
                for key in paths:
                    if isinstance(fields[key], bytes):
                        fields[key] = Blob(self.sock, fields[key], temp=self.temp, inline=True)
                for key in raw:
                    fields[key] = read_bytes(fields[key])
                for key in raws:
                    if fields[key] is not None:
                        fields[key] = [read_bytes(v) for v in fields[key]]
                return ty(**fields)

            return record

        # Whether a slot holds stored descriptors varies by batch (a block of
        # small values is inline), so the decoders depend on the layout too.
        layout = tuple(stored(field.type) for field in self.batch.schema)
        key = id(projection), annotation, layout
        if key not in self.projections:
            record = None
            if "Slot" in projection:
                fields = [("", projection["Slot"], nested(annotation, projection["Slot"]))]
            else:
                name, columns = projection["Record"]
                record = record_type(self.module, name)
                hints = get_type_hints(record)
                fields = [(k, v, nested(hints[k], v)) for k, v in columns.items()]
            self.projections[key] = self.data.project(fields, record)
        return self.projections[key]

    def resolve(self, arg, index, annotation=None, slot=None):
        kind, payload = next(iter(arg.items()))
        ty = optional(annotation)
        if kind == "Literal":
            value = json.loads(payload)
            if value is not None and ty in (Path, bytes):
                raw = base64.b64decode(value, validate=True)
                return Blob(self.sock, raw, temp=self.temp, inline=True) if ty is Path else raw
            if value is not None and ty is datetime:
                return Inputs.timestamp(value)
            if type(value) is int and ty is float:
                return float(value)
            return value
        if kind == "Tensor":
            shape, raw = payload
            key = tuple(shape), raw
            if key not in self.tensors:
                values = json.loads(raw)
                if len(shape) < 2 or not values or len(values) != math.prod(map(int, shape[1:])):
                    raise ValueError("invalid tensor constant")
                if shape[0].startswith("f"):
                    code = {"f16": "e", "f32": "f", "f64": "d"}[shape[0]]
                    layout = struct.Struct(f"{len(values)}{code}")
                    values = list(layout.unpack(layout.pack(*values)))
                self.tensors[key] = values
            return self.tensors[key].copy()
        if kind == "Secret":
            return os.environ["TL_SECRET_" + payload]
        if kind == "List":
            args = get_args(ty)
            return [self.resolve(x, index, args[0] if args else None) for x in payload]
        if kind == "Tuple":
            return tuple(self.resolve(x, index, t) for x, t in zip(payload, get_args(ty), strict=True))
        if kind == "Record":
            name, attrs = payload
            cls = record_type(self.module, name)
            hints = get_type_hints(cls)
            return cls(**{k: self.resolve(v, index, hints[k]) for k, v in attrs.items()})
        if kind == "Input":
            return self.input(payload, index, ty, slot)
        raise ValueError(f"unknown argument kind {kind}")

    def length(self, domain, slot):
        return self.lengths.get(slot, self.lengths.get(domain, self.batch.num_rows))

    def input(self, source, index, ty, slot):
        inner, mode, domain = source["value"], source["delivery"], source["domain"]
        if mode == "Row":
            return self.projection(inner, ty)(index)
        if mode in ("Latest", "Value"):
            size = self.length(domain, slot)
            if not size or (mode == "Value" and size != 1):
                raise ValueError(f"missing or invalid {mode} input")
            if mode == "Latest" and domain in self.latest:
                if isinstance(index, Selection):
                    index = index.ordinal
                ordinal = index.start if isinstance(index, range) else index
                if ordinal >= len(self.latest[domain]):
                    raise ValueError("missing latest selection")
                return self.projection(inner, ty)(self.latest[domain][ordinal])
            return self.projection(inner, ty)(size - 1)
        if mode == "Broadcast":
            if slot in self.broadcasts:
                return self.broadcasts[slot]
            indices = range(self.length(domain, slot))
        elif mode == "Batch":
            indices = index
        elif mode in ("List", "Iterator"):
            indices = range(self.length(domain, slot)) if slot in self.more else index.rows[domain]
        else:
            raise ValueError(f"unknown delivery mode {mode}")
        args = get_args(ty)
        element = args[0] if args else None
        projection = self.projection(inner, element)
        if mode == "Iterator":
            rows = projection.rows(indices)
            if slot in self.more:
                rows = self.pages(slot, source, element, rows)
            return self.consumed(slot, rows) if slot in self.positions else rows
        if mode == "Broadcast":
            return self.broadcasts.setdefault(slot, _Broadcast(projection.rows(indices)))
        return projection.collect(indices)

    def bind(self, fn, arguments):
        target = fn.__init__ if inspect.isclass(fn) else fn if inspect.isroutine(fn) else fn.__call__
        hints = get_type_hints(target, localns=TENSOR_ELEMENTS)
        params = list(inspect.signature(fn).parameters)
        positional = sorted((int(k[4:]), v) for k, v in arguments.items() if k.startswith("pos:"))
        keywords = {k[3:]: v for k, v in arguments.items() if k.startswith("kw:")}
        if len(positional) + len(keywords) != len(arguments):
            raise ValueError("invalid argument slots")

        def bind(arg, annotation, slot):
            source = arg.get("Input")
            if source and source["delivery"] == "Row":
                return self.projection(source["value"], annotation)
            return partial(self.resolve, arg, annotation=annotation, slot=slot)

        args = [bind(v, hints.get(params[i]), f"pos:{i}") for i, v in positional]
        kwargs = {k: bind(v, hints.get(k), f"kw:{k}") for k, v in keywords.items()}
        return Call(fn, args, kwargs)
