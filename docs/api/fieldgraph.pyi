"""Fieldgraph Python Thin Client SDK — frozen API stub (Pure Value-Edge).

Pipelines, schemas, views, actors, and workers are declared in `.tlane`/`.trun` files.
This SDK is the thin client for querying, mutating `from_store` root sources, calling actors,
monitoring jobs, and interactively checking, planning, running, and debugging `.tlane`/`.trun`
pipelines from Python or notebooks.
"""

from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from typing import Any, Self

import pyarrow as pa

class VersionGone(Exception):
    """The run or version a query names was removed by retention and `fg gc`."""

class PermissionDenied(Exception):
    """The token does not give access to that organization, project, job, source or blob."""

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
        lane: str | None,
        query: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        var_file: str | None = None,
    ) -> Result:
        """Run a SQL query resolving tables/columns strictly from `lane` (or `fg.*` system tables when `lane=None`)."""

    def get(
        self,
        lane: str | None,
        ref: str,
        *,
        var_file: str | None = None,
    ) -> Any:
        """Materialize a column (`"table.col"`), a stored value name, or a 64-hex blob hash (`lane=None` allowed for blobs)."""

    def append(
        self,
        lane: str,
        target: str,
        rows: Iterable[Mapping[str, Any] | Any],
        *,
        var_file: str | None = None,
    ) -> None:
        """Append new rows to a mutable root source declared in `lane` (validates schema against `.tlane`)."""

    def upsert(
        self,
        lane: str,
        target: str,
        rows: Iterable[Mapping[str, Any] | Any],
        *,
        var_file: str | None = None,
    ) -> None:
        """Insert or update rows by `id` in a mutable root source declared in `lane`."""

    def delete(
        self,
        lane: str,
        target: str,
        *,
        ids: Sequence[str] | None = None,
        where: str | None = None,
        var_file: str | None = None,
    ) -> None:
        """Delete rows by `ids` or SQL `where` predicate from a mutable root source declared in `lane`."""

    def replace(
        self,
        lane: str,
        target: str,
        rows: Iterable[Mapping[str, Any] | Any],
        *,
        var_file: str | None = None,
    ) -> None:
        """Replace all rows of a mutable root source declared in `lane`."""

    def actor(self, name: str, *, idle: str | None = "10m") -> Actor:
        """Connect to a declared actor for RPC (`actor.method(...).result()`)."""

    def job(self, id: str) -> Job:
        """Open an existing job handle by ID."""

    def check_lane(self, path_or_src: str, *, strict: bool = False) -> dict[str, Any]:
        """Parse, resolve, and statically check a `.tlane`/`.trun` file path or inline source."""

    def plan_lane(
        self, path_or_src: str, *, target: str | None = None, branch: str | None = None
    ) -> dict[str, Any]:
        """Compute static cache-hit vs stale plan for a `.tlane`/`.trun` file or source."""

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
        description: str | None = None,
        branch: str | None = None,
        scratch: bool = False,
        replace: Sequence[str] = (),
        var_files: Sequence[str] | None = None,
    ) -> Job:
        """Submit a `.tlane`/`.trun` file or inline source for execution and return a `Job`."""

    def preview(
        self,
        lane: str,
        target: str,
        *,
        limit: int = 3,
        ids: Sequence[str] | None = None,
        var_file: str | None = None,
    ) -> list[dict[str, Any]]:
        """Preview decoded rows of a table (`"table"`) or column (`"table.col"`) resolved via `lane`."""

    def inputs(
        self,
        lane: str,
        target: str,
        *,
        id: str,
        var_file: str | None = None,
    ) -> dict[str, Any]:
        """Fetch decoded input columns for row `id`, materializing blobs as local `Path`s."""

    def trace(
        self,
        lane: str,
        target: str,
        *,
        id: str,
        var_file: str | None = None,
    ) -> dict[str, Any]:
        """Fetch decoded row `id`, errors, and job logs for `target` resolved via `lane` (or `job:<id>`)."""

    @property
    def cache(self) -> CacheManager:
        """Dollar-priced cache manager (`summary`, `simulate`, `gc`, `pin`, `unpin`, `drop`)."""

    def gc(self, target: str | None = None) -> dict[str, Any]:
        """Run garbage collection on unreferenced containers, blobs, and cache entries."""

class CacheManager:
    def summary(self, *, pricing: dict[str, Any] | None = None) -> dict[str, Any]: ...
    def simulate(
        self,
        *,
        mode: str = "budget",
        max_gb: float | None = None,
        max_usd_mo: float | None = None,
        retention_days: float | None = None,
        pricing: dict[str, Any] | None = None,
    ) -> dict[str, Any]: ...
    def gc(
        self,
        *,
        mode: str = "budget",
        max_gb: float | None = None,
        max_usd_mo: float | None = None,
        retention_days: float | None = None,
        pricing: dict[str, Any] | None = None,
    ) -> dict[str, Any]: ...
    def pin(self, key: str, *, kind: str = "edge", label: str | None = None) -> None: ...
    def unpin(self, key: str, *, kind: str = "edge") -> None: ...
    def drop(self, target: str, *, dry_run: bool = True, force: bool = False) -> dict[str, Any]: ...

def inspect_lane(tlane: str, tvar: str | None = None) -> dict[str, Any]:
    """Parse `.tlane` (and optional `.tvar`) with `fg-lane` and return schemas, ops, values, and DAG."""

class Job:
    id: str

    @property
    def status(self) -> str: ...
    def wait(self, timeout: float | None = None) -> Job: ...
    def cancel(self) -> None: ...
    def progress(self) -> Result: ...
    def logs(self, *, op: str | None = None, follow: bool = False) -> Iterator[str]: ...
    def pin(self) -> None: ...
    def unpin(self) -> None: ...
    def tag(self, name: str) -> None: ...

class Result:
    def __iter__(self) -> Iterator[pa.RecordBatch]: ...
    def to_arrow(self) -> pa.Table: ...
    def to_pandas(self) -> Any: ...
    def to_pylist(self) -> list[dict[str, Any]]: ...
    def take(self, max_rows: int) -> tuple[list[str], list[dict[str, Any]], int, bool]: ...

class Actor:
    def __getattr__(self, method: str) -> Callable[..., Future]: ...
    def stop(self) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(self, *exc: object) -> None: ...

class Future:
    def result(self, timeout: float | None = None) -> Any: ...
