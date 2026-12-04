"""Fieldgraph Python Thin Client SDK — frozen API stub.

Pipelines, schemas, recipes, views, actors, and workers are declared in `.lane` files.
This SDK is the thin client for querying, mutating editable tables, calling actors,
monitoring jobs, and interactively checking, planning, running, and debugging `.lane`
pipelines from Python or notebooks.
"""

from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from typing import Any, Self

import pyarrow as pa

class TableExistsError(Exception):
    """Raised when `p.table(name, rows)` is called on an existing table without `replace=True`."""

class RecipeConflict(Exception):
    """Two running jobs define different recipes for one column."""

class VersionGone(Exception):
    """The version a query or view names was removed by retention and `fg gc`."""

class PermissionDenied(Exception):
    """The token does not give access to that organization, project, job, table or blob."""

def project(
    name: str,
    *,
    store: str | None = None,
    cluster: str | None = None,
) -> Project:
    """Open or create a Fieldgraph project.

    `store`: local path or object-store URL; defaults to the local store.
    `cluster`: coordinator address; `None` runs locally in-process.
    """

class Project:
    name: str

    def sql(
        self,
        query: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Result:
        """Run a SQL query over tables and `fg.*` system tables. Streams Arrow batches."""

    def get(self, ref: str) -> Any:
        """Materialize a column (`"table.col"`), a stored value name, or a 64-hex blob hash."""

    def table(
        self,
        name: str,
        rows: Iterable[Mapping[str, Any] | Any] | None = None,
        *,
        replace: bool = False,
    ) -> TableHandle:
        """Open an existing table (`rows=None`) or create/sync an editable table.

        When `rows` is given and the table already exists, raises `TableExistsError`
        unless `replace=True`.
        """

    def actor(self, name: str, *, idle: str | None = "10m") -> Actor:
        """Connect to a declared actor for RPC (`actor.method(...).result()`)."""

    def job(self, id: str) -> Job:
        """Open an existing job handle by ID."""

    def check_lane(self, path_or_src: str, *, strict: bool = False) -> dict[str, Any]:
        """Parse, resolve, and statically check a `.lane` file path or inline source."""

    def plan_lane(self, path_or_src: str, *, target: str | None = None) -> dict[str, Any]:
        """Compute static cache-hit vs stale plan for a `.lane` file or source."""

    def run_lane(
        self,
        path_or_src: str,
        *,
        target: str | None = None,
        limit: int | None = None,
        follow: bool = False,
        keep: Sequence[str] = (),
        refresh: Sequence[str] = (),
        tag: str | None = None,
        scratch: bool = False,
        replace: Sequence[str] = (),
    ) -> Job:
        """Submit a `.lane` file or inline source for execution and return a `Job`."""

    def preview(
        self,
        target: str,
        *,
        limit: int = 3,
        ids: Sequence[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Preview decoded rows of a table (`"table"`) or column (`"table.col"`)."""

    def inputs(self, target: str, *, id: str) -> dict[str, Any]:
        """Fetch decoded input columns for row `id`, materializing blobs as local `Path`s."""

    def trace(self, table: str, *, id: str) -> dict[str, Any]:
        """Fetch decoded row `id`, current recipes, and any recorded errors for `table`."""

    def drop(self, name: str) -> None:
        """Drop a table or view."""

    def rename(self, old: str, new: str) -> TableHandle:
        """Rename a table or view."""

    def gc(self, target: str | None = None) -> dict[str, Any]:
        """Run garbage collection on unreferenced versions, blobs, and cache entries."""

class TableHandle:
    name: str

    def append(self, rows: Iterable[Mapping[str, Any] | Any]) -> None:
        """Append new rows to this editable table."""

    def upsert(self, rows: Iterable[Mapping[str, Any] | Any]) -> None:
        """Insert or update rows by `id` in this editable table."""

    def delete(
        self,
        *,
        ids: Sequence[str] | None = None,
        where: str | None = None,
    ) -> None:
        """Delete rows by `ids` or by a SQL `where` predicate (provide exactly one)."""

class Job:
    id: str

    @property
    def status(self) -> str: ...
    def wait(self, timeout: float | None = None) -> Job: ...
    def cancel(self) -> None: ...
    def progress(self) -> Result: ...
    def logs(self, *, op: str | None = None, follow: bool = False) -> Iterator[str]: ...
    def pin(self) -> None: ...
    def tag(self, name: str) -> None: ...

class Result:
    def __iter__(self) -> Iterator[pa.RecordBatch]: ...
    def to_arrow(self) -> pa.Table: ...
    def to_pandas(self) -> Any: ...
    def to_pylist(self) -> list[dict[str, Any]]: ...

class Actor:
    def __getattr__(self, method: str) -> Callable[..., Future]: ...
    def stop(self) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(self, *exc: object) -> None: ...

class Future:
    def result(self, timeout: float | None = None) -> Any: ...
