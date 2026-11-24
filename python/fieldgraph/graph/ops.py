"""`fg.op`, `fg.graph`, `fg.Batch`, `fg.secret`: wrapping functions as nodes. The shape of
a call comes from the function's signature and the arguments it is called with (design 3.1)."""

from __future__ import annotations

import collections.abc
import functools
import inspect
import json
import numbers
import sys
import types
import typing
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import Any

from fieldgraph import _native
from fieldgraph.cache import keys as _keys
from fieldgraph.cache.keys import _keyed_by_mode, blake3_hex, env_packages, reached, value_hash
from fieldgraph.graph.refs import CallNode, Column, GraphNode, Table, Value, capture
from fieldgraph.tables import codec

_STREAM_ORIGINS = {
    collections.abc.Iterator,
    collections.abc.Iterable,
    collections.abc.Generator,
    collections.abc.AsyncIterator,
    collections.abc.AsyncIterable,
}


class Batch:
    def __init__(
        self,
        *,
        max_items: int = 32,
        max_cost: float | None = None,
        cost: str | Callable[..., float] | None = None,
        max_wait_ms: int = 50,
    ) -> None:
        if not isinstance(max_items, int) or max_items < 1:
            raise ValueError("Batch(max_items=) must be a positive int")
        if max_cost is not None and max_cost <= 0:
            raise ValueError("Batch(max_cost=) must be positive")
        if max_cost is not None and cost is None:
            raise ValueError("Batch(max_cost=) needs cost= (a column name or a function of the row)")
        if cost is not None and not (isinstance(cost, str) or callable(cost)):
            raise TypeError("Batch(cost=) is a column name or a function")
        if max_wait_ms < 0:
            raise ValueError("Batch(max_wait_ms=) must be >= 0")
        self._max_items = max_items
        self._max_cost = max_cost
        self._cost = cost
        self._max_wait_ms = max_wait_ms

    def _spec(self) -> dict[str, Any]:
        cost: dict[str, str] | str | None = None
        if isinstance(self._cost, str):
            cost = {"column": self._cost}
        elif callable(self._cost):
            cost = "callable"
        return {
            "max_items": self._max_items,
            "max_cost": self._max_cost,
            "cost": cost,
            "max_wait_ms": self._max_wait_ms,
        }

    def __repr__(self) -> str:
        return f"Batch(max_items={self._max_items}, max_cost={self._max_cost}, cost={self._cost!r})"


class Secret:
    """Placeholder for a secret: resolved on the worker, only its name is hashed."""

    def __init__(self, name: str):
        if not isinstance(name, str) or not name:
            raise ValueError("fg.secret() takes a non-empty name")
        self.__fg_secret__ = name

    def __repr__(self) -> str:
        return f"secret({self.__fg_secret__!r})"


def secret(name: str) -> Any:
    """Argument placeholder resolved on the worker (env var or `fg secret set`)."""
    return Secret(name)


def _is_stream_annotation(a: Any) -> bool:
    origin = typing.get_origin(a) or a
    return origin in _STREAM_ORIGINS


_registry: dict[str, tuple[Any, str]] = {}


def _target(fn: Any) -> Callable[..., Any]:
    return fn.__call__ if isinstance(fn, type) else fn


class Op:
    """A wrapped function, async function, generator or class."""

    name: str

    def __init__(
        self,
        fn: Callable[..., Any],
        *,
        name: str | None,
        init: Mapping[str, Any] | None,
        batch: Batch | None,
        by: str | None,
        key: str | None,
        stream: Sequence[str],
        concurrency: int,
        retries: int,
        timeout: float | None,
        resume: str | None,
    ):
        if not callable(fn):
            raise TypeError("fg.op wraps a function, async function, generator or class")
        self._fn = fn
        self._is_class = isinstance(fn, type)
        target = _target(fn)
        self.name = name or getattr(fn, "__qualname__", None) or repr(fn)
        if init is not None and not self._is_class:
            raise ValueError(f"op {self.name!r}: init= is only for classes")
        if batch is not None and not isinstance(batch, Batch):
            raise TypeError("batch= takes an fg.Batch")
        if concurrency < 1 or retries < 1 or (timeout is not None and timeout <= 0):
            raise ValueError("concurrency >= 1, retries >= 1 (attempts) and timeout > 0 are required")
        if isinstance(stream, str):
            raise TypeError("stream= is a sequence of parameter names, e.g. stream=['rows']")
        sig = inspect.signature(target)
        params = list(sig.parameters.values())
        if self._is_class and params and params[0].name == "self":
            params = params[1:]
        try:
            hints = typing.get_type_hints(target)
        except Exception:
            hints = {}
        names = [p.name for p in params]
        for s in stream:
            if s not in names:
                raise ValueError(f"op {self.name!r}: stream= names unknown parameter {s!r}")
        self._params = params
        self._signature = sig.replace(parameters=params)
        self._streams = [
            p.name for p in params if p.name in stream or _is_stream_annotation(hints.get(p.name))
        ]
        self._is_generator = inspect.isgeneratorfunction(target) or inspect.isasyncgenfunction(target)
        self._yield_schema = (
            codec.declared_schema(_yielded_type(hints.get("return"))) if self._is_generator else None
        )
        self._is_async = inspect.iscoroutinefunction(target) or inspect.isasyncgenfunction(target)
        if batch is not None and (self._is_generator or self._streams):
            raise ValueError(f"op {self.name!r}: batch= is for 1→1 ops only (no yield, no stream parameters)")
        if batch is not None and isinstance(batch._cost, str) and batch._cost in names:
            # A column of the table the op reads is checked when a job is planned.
            item = _batched_item(hints.get(batch._cost))
            if item is not None and not _is_number(item):
                raise TypeError(
                    f"op {self.name!r}: Batch(cost={batch._cost!r}) names a parameter whose values "
                    f"are {getattr(item, '__name__', item)}, not numbers"
                )
        if by is not None and not self._streams:
            raise ValueError(f"op {self.name!r}: by= needs a stream parameter")
        # An actor's state (design 3.11) is a parameter of its class's `__init__`.
        self._resume_init = self._is_class and resume is not None and resume not in names
        if self._resume_init:
            init_names = list(inspect.signature(fn).parameters)
            try:
                hints = {**typing.get_type_hints(fn.__init__), **hints}
            except Exception:
                pass
            if resume not in init_names:
                raise ValueError(f"op {self.name!r}: resume= names unknown parameter {resume!r}")
            if resume not in hints:
                raise ValueError(f"op {self.name!r}: resume= names {resume!r}, which has no type annotation")
        elif resume is not None:
            if resume not in names:
                raise ValueError(f"op {self.name!r}: resume= names unknown parameter {resume!r}")
            if resume not in hints:
                raise ValueError(f"op {self.name!r}: resume= names {resume!r}, which has no type annotation")
            if not self._is_generator:
                raise ValueError(f"op {self.name!r}: resume= is for generators")
        if key != "id" and not self._is_generator:
            raise ValueError(
                f"op {self.name!r}: key= names the id field of yielded records; this op does not yield"
            )
        if concurrency > 1 and not self._is_async:
            raise ValueError(f"op {self.name!r}: concurrency= is for async def functions")
        self._init = dict(init or {})
        self._init_values = {k: v for k, v in self._init.items() if isinstance(v, Value)}
        for k, v in self._init_values.items():
            if not isinstance(v._node, CallNode):
                raise TypeError(f"op {self.name!r}: init {k!r} must be the result of a call")
        self._batch = batch
        self._by = by
        self._key = key
        self._stream = list(stream)
        self._concurrency = concurrency
        self._retries = retries
        self._timeout = timeout
        self._resume = resume
        self._hints = hints

        r = reached(fn, self.name)
        self._reached = r
        self._code_hash = r.code_hash
        self._reaches = r.reaches
        self._draws = r.draws
        # The env of the worker serving it (`p.worker(env=)`; None: the client's): its
        # package versions enter the key (rule 2).
        self._env: str | None = None
        self._init_hashes: dict[tuple[str | None, bool], str] = {}
        init_hash = self._init_hash(False)
        shape_bits = self._shape_bits(init_hash)
        # The same definition in another project takes Values of that project's data: the
        # clash check compares definitions with init Values as placeholders.
        defined = {k: "<value>" if k in self._init_values else v for k, v in self._init.items()}
        definition = shape_bits.replace(init_hash, value_hash(defined))
        prev = _registry.get(self.name)
        if prev is not None and prev[0] is fn and prev[1] != definition:
            raise ValueError(f"two different ops are named {self.name!r}; give one a distinct name=")
        _registry[self.name] = (fn, definition)
        self._doc = inspect.getdoc(fn)

    def __repr__(self) -> str:
        return f"Op({self.name})"

    def __setstate__(self, state: dict[str, Any]) -> None:
        if "_reached" not in state:
            # Pickled by an earlier release (a stored job's code): its key used the legacy labels.
            from fieldgraph.cache.keys import Reached

            packages = state.pop("_packages")
            state.pop("_op_key", None)
            state["_reached"] = Reached(
                code_hash="",
                names=sorted(packages),
                packages=packages,
                reaches=state.get("_reaches", []),
                draws=state.get("_draws", False),
                legacy_code_hash=state["_code_hash"],
            )
            state.setdefault("_env", None)
            state.setdefault("_init_hashes", {})
        self.__dict__.update(state)

    def _init_hash(self, legacy: bool) -> str:
        at = (self._env, legacy)
        if self._init_values or at not in self._init_hashes:
            h = value_hash(self._init, env=self._env, legacy=legacy)
            if self._init_values:
                return h
            self._init_hashes[at] = h
        return self._init_hashes[at]

    def _shape_bits(self, init_hash: str) -> str:
        return json.dumps(
            {
                "key": self._key,
                "stream": sorted(self._streams),
                "generator": self._is_generator,
                "class": self._is_class,
                "resume": self._resume,
                "init": init_hash,
            },
            sort_keys=True,
        )

    @property
    def _packages(self) -> dict[str, str]:
        """The versions its key names: of the packages it imports, in its worker's env."""
        if _keys.LEGACY_ONLY:
            return self._reached.packages
        return env_packages(self.name, self._reached.names, self._env, self._reached.packages)

    @property
    def _op_key(self) -> str:
        if _keys.LEGACY_ONLY:
            return self._legacy_op_key
        packages = sorted(self._packages.items())
        return blake3_hex(f"{self._code_hash}|{packages}|{self._shape_bits(self._init_hash(False))}".encode())

    @property
    def _legacy_op_key(self) -> str:
        """The key the walker of earlier releases gave (redesign-step1.md 1.4)."""
        r = self._reached
        bits = self._shape_bits(self._init_hash(True))
        return blake3_hex(f"{r.legacy_code_hash}|{sorted(r.packages.items())}|{bits}".encode())

    @property
    def _legacy_env(self) -> bool:
        """Whether its worker's env has the versions the client's lock names, as earlier
        releases required: only then does a legacy key name the same code and packages."""
        return self._packages == self._reached.packages

    def _key_rest(self, node: CallNode, legacy: bool) -> str:
        """What a call's key base hashes after the op key: its plain arguments, the kinds of
        its other arguments, and the tables a call reading whole tables reads."""
        hashes = node.hashes
        if legacy or self._env is not None:
            hashes = {
                k: value_hash(v, env=self._env, legacy=legacy) if _keyed_by_mode(v) else hashes[k]
                for k, v in node.consts.items()
            }
        return (
            "|".join(f"{k}={h}" for k, h in sorted(hashes.items()))
            + "|"
            + "|".join(f"{name}:{_arg_kind(v, legacy)}" for name, v in node.args)
            + "|"
            # A call reading whole tables is a call site of those tables (by name, not
            # version: it continues over a grown input). Per-row ops stay table-free, so a
            # cell computed through a view of a slice is a hit for the full table.
            + (
                "|".join(
                    f"{name}@{_site(v, legacy)}" for name, v in node.args if isinstance(v, Column | Table)
                )
                if node.shape in ("stream", "reduce")
                else ""
            )
        )

    def _annotation(self, param: str) -> str | None:
        """`module:qualname` of the resume parameter's annotated type (`X | None` gives X)."""
        if param != self._resume:
            return None
        from fieldgraph.tables.codec import class_name

        hint = self._resume_type()
        return class_name(hint) if isinstance(hint, type) else None

    def _resume_type(self) -> Any:
        """The type the `resume=` parameter is annotated with (`X | None` gives X)."""
        hint = self._hints.get(self._resume)
        args = [a for a in typing.get_args(hint) if a is not type(None)] if typing.get_origin(hint) else []
        return args[0] if args else hint

    def _stores(self, default: bool) -> bool:
        """Whether its outputs are stored: when one is named (an actor's log is), it is a DDP
        group, or it resumes (resuming reads its stored yields)."""
        return default or self._resume is not None

    def _spec(self, store: bool) -> dict[str, Any]:
        return {
            "name": self.name,
            "op_key": self._op_key,
            "legacy_op_key": self._legacy_op_key if self._legacy_env and not _keys.LEGACY_ONLY else None,
            "code_hash": self._code_hash,
            "packages": self._packages,
            "reaches": self._reaches,
            "init": repr(self._init) if self._init else "",
            "doc": self._doc,
            "is_class": self._is_class,
            "is_async": self._is_async,
            "is_generator": self._is_generator,
            "params": [
                {"name": p.name, "stream": p.name in self._streams, "annotation": self._annotation(p.name)}
                for p in self._params
            ]
            + (
                [{"name": self._resume, "stream": False, "annotation": self._annotation(self._resume)}]
                if self._resume_init
                else []
            ),
            "init_values": [{"param": k, "node": v._node.id} for k, v in self._init_values.items()],
            "yield_schema": self._yield_schema,
            "options": {
                "batch": self._batch._spec() if self._batch else None,
                "by": self._by,
                "key": self._key,
                "store": store,
                "concurrency": self._concurrency,
                "retries": self._retries,
                "timeout": self._timeout,
                "resume": self._resume,
            },
        }

    def __call__(self, *args: Any, **kwargs: Any) -> Column | Table | Value:
        try:
            bound = self._signature.bind(*args, **kwargs)
        except TypeError as e:
            raise TypeError(f"op {self.name!r}: {e}") from None
        bound.apply_defaults()
        row_tables: list[Table] = []
        arg_specs: list[tuple[str, Any]] = []
        consts: dict[str, Any] = {}
        has_stream = False
        for p in self._params:
            if p.kind == p.VAR_POSITIONAL:
                raise TypeError(f"op {self.name!r}: *args parameters are not supported")
            if p.kind == p.VAR_KEYWORD:
                for k, v in bound.arguments.get(p.name, {}).items():
                    if isinstance(v, Column | Table | Value):
                        raise TypeError(
                            f"op {self.name!r}: **{p.name} takes plain values, not {type(v).__name__}"
                        )
                    consts[k] = v
                continue
            v = bound.arguments.get(p.name)
            if isinstance(v, Column):
                if p.name in self._streams:
                    has_stream = True
                else:
                    row_tables.append(v._table)
                arg_specs.append((p.name, v))
            elif isinstance(v, Table):
                if p.name in self._streams:
                    has_stream = True
                else:
                    row_tables.append(v)
                arg_specs.append((p.name, v))
            elif isinstance(v, Value):
                arg_specs.append((p.name, v))
            elif isinstance(v, list | tuple | dict) and _contains_ref(v):
                template, columns = _template(self.name, p.name, v)
                for i, c in enumerate(columns):
                    row_tables.append(c._table)
                    arg_specs.append((f"{p.name}#{i}", c))
                consts[p.name] = template
            else:
                if p.name in self._streams and v is not None:
                    raise TypeError(
                        f"op {self.name!r}: stream parameter {p.name!r} takes a Table or a Column, "
                        f"not {type(v).__name__}"
                    )
                consts[p.name] = v
        tables = {id(t): t for t in row_tables}
        if len(tables) > 1:
            names = sorted(str(t.name) for t in tables.values())
            raise ValueError(f"op {self.name!r}: all columns of one call come from one table (got {names})")
        row_table = next(iter(tables.values()), None)
        if self._is_generator:
            shape = (
                ("expand_stream" if row_table else "stream")
                if has_stream
                else ("expand" if row_table else "source")
            )
        else:
            shape = (
                ("row_stream" if row_table else "reduce") if has_stream else ("row" if row_table else "value")
            )
        hashes = {}
        for k, v in consts.items():
            try:
                hashes[k] = value_hash(v)
            except TypeError as e:
                raise TypeError(f"op {self.name!r}: argument {k!r}: {e}") from None
        node = CallNode(self, shape, arg_specs, consts, row_table, hashes)
        if shape in ("row", "row_stream"):
            col = Column(row_table, f"~{node.id}", node)
            row_table._hidden[node.id] = node
            return col
        if shape in ("reduce", "value"):
            return Value(node)
        project = row_table._project if row_table is not None else _project_of(arg_specs)
        return Table(project, node=node)


def _site(v: Column | Table, legacy: bool) -> str:
    """Which table an argument reads: its name, or the name a run gives an unnamed output
    (from its call site), whether or not a run has named it yet."""
    from fieldgraph.graph.spec import anonymous_name

    t = v._table if isinstance(v, Column) else v
    where = t.name if t.name and not (legacy and t._anonymous) else anonymous_name(t._node, legacy)
    return f"{where}.{v._name}" if isinstance(v, Column) else where


def _arg_kind(v: Any, legacy: bool) -> str:
    if isinstance(v, Column):
        return "col:" + ".".join(v._fields)
    if isinstance(v, Table):
        return "rows"
    # A Value names its producing call site, so two calls taking different Values never
    # share a key base (`.result` and committed Values are found by it).
    base = getattr(v._node, "legacy_key_base" if legacy else "key_base", None)
    if base is None:
        base = getattr(v._node, "key_base", "")
    return f"value:{base}:{'.'.join(v._fields)}"


class Slot:
    """Where the i-th Column of a list/dict argument goes; the worker fills it per row."""

    def __init__(self, index: int):
        self.index = index

    def __fg_identity__(self) -> str:
        return f"slot:{self.index}"

    def __repr__(self) -> str:
        return f"<column {self.index}>"


def _template(op: str, param: str, v: Any) -> tuple[Any, list[Column]]:
    """A list/dict argument with its Columns replaced by Slots, and those Columns in order."""
    columns: list[Column] = []

    def walk(x: Any) -> Any:
        if isinstance(x, Column):
            columns.append(x)
            return Slot(len(columns) - 1)
        if isinstance(x, Table | Value):
            raise TypeError(f"op {op!r}: argument {param!r}: only Columns can be nested in lists and dicts")
        if isinstance(x, dict):
            return {k: walk(y) for k, y in x.items()}
        if isinstance(x, list | tuple):
            return type(x)(walk(y) for y in x)
        return x

    return walk(v), columns


def fill(template: Any, values: dict[int, Any]) -> Any:
    """The argument of one row: the template with each Slot replaced by its value."""
    if isinstance(template, Slot):
        return values[template.index]
    if isinstance(template, dict):
        return {k: fill(y, values) for k, y in template.items()}
    if isinstance(template, list | tuple):
        return type(template)(fill(y, values) for y in template)
    return template


def _contains_ref(v: Any) -> bool:
    items = v.values() if isinstance(v, dict) else v
    return any(
        isinstance(x, Column | Table | Value) or (isinstance(x, list | tuple | dict) and _contains_ref(x))
        for x in items
    )


_projects: list[Any] = []


def _project_of(args: list[tuple[str, Any]]) -> Any:
    for _, v in args:
        if isinstance(v, Table):
            return v._project
        if isinstance(v, Column):
            return v._table._project
        if isinstance(v, Value) and v._table is not None:
            return v._table._project
    return _current_project()


def _current_project() -> Any:
    if not _projects:
        raise RuntimeError("create a project with fg.project() before calling a source op")
    return _projects[-1]


def op(
    fn: Callable[..., Any],
    *,
    name: str | None = None,
    init: Mapping[str, Any] | None = None,
    batch: Batch | None = None,
    by: str | None = None,
    key: str | None = "id",
    stream: Sequence[str] = (),
    concurrency: int = 1,
    retries: int = 3,
    timeout: float | None = None,
    resume: str | None = None,
) -> Op:
    """Wrap a function, async function, generator or class; its signature decides its shape."""
    return Op(
        fn,
        name=name,
        init=init,
        batch=batch,
        by=by,
        key=key,
        stream=stream,
        concurrency=concurrency,
        retries=retries,
        timeout=timeout,
        resume=resume,
    )


def graph(fn: Callable[..., Any]) -> Callable[..., Any]:
    """Decorator: a function wiring ops becomes one named node, e.g. a pipeline stage."""
    if not callable(fn):
        raise TypeError("@fg.graph decorates a function")

    @functools.wraps(fn)
    def call(*args: Any, **kwargs: Any) -> Any:
        passed = list({id(t): t for t in _tables_in((args, kwargs))}.values())
        before = {id(t): set(t._columns) for t in passed}
        with capture() as captured:
            out = fn(*args, **kwargs)
        nodes = [n for n in captured if not isinstance(n, Table)]
        for t in passed:
            added = sorted(set(t._columns) - before[id(t)])
            if added:
                for c in added:
                    t._columns.pop(c)
                raise ValueError(
                    f"@fg.graph {fn.__qualname__} added columns {added} to table {t.name!r}, which was "
                    "passed in: a graph never adds columns to its inputs; return the Column and let "
                    "the caller name it, or create and name a table inside the graph"
                )
        inner_keys = [
            getattr(n, "key_base", None) or (_native.normalized_sql(n.sql) if n.kind == "view" else n.kind)
            for n in nodes
        ]
        key = blake3_hex(("graph|" + fn.__qualname__ + "|" + "|".join(str(k) for k in inner_keys)).encode())
        tables = [t for t in captured if isinstance(t, Table)]
        GraphNode(fn.__qualname__, nodes, key, inspect.getdoc(fn), tables)
        return out

    call.__fg_graph__ = fn.__qualname__  # type: ignore[attr-defined]
    return call


def _batched_item(tp: Any) -> Any:
    """`T` of a batched parameter annotated `list[T]` (or `Sequence[T]`), without `None`."""
    args = typing.get_args(tp)
    if typing.get_origin(tp) not in (list, collections.abc.Sequence) or len(args) != 1:
        return None
    item = args[0]
    if typing.get_origin(item) in (typing.Union, types.UnionType):
        rest = [a for a in typing.get_args(item) if a is not type(None)]
        item = rest[0] if len(rest) == 1 else None
    return item if isinstance(item, type) else None


def _is_number(t: type) -> bool:
    np = sys.modules.get("numpy")
    return (issubclass(t, numbers.Real) and t is not bool) or (np is not None and issubclass(t, np.number))


def _yielded_type(ret: Any) -> Any:
    """`T` of a generator annotated `Iterator[T]`, `Iterable[T]` or `Generator[T, ...]`."""
    if typing.get_origin(ret) in _STREAM_ORIGINS:
        args = typing.get_args(ret)
        return args[0] if args else None
    return None


def _tables_in(v: Any) -> Iterator[Table]:
    if isinstance(v, Table):
        yield v
    elif isinstance(v, dict):
        for x in v.values():
            yield from _tables_in(x)
    elif isinstance(v, list | tuple):
        for x in v:
            yield from _tables_in(x)
