"""Fieldgraph: slim Thin Client SDK and Worker Runtime. API: docs/api/fieldgraph.pyi."""

import os as _os

# pyarrow's bundled jemalloc is built with `background_thread:true`: threads that never exit.
_os.environ.setdefault("JE_ARROW_MALLOC_CONF", "background_thread:false")
# pyarrow loads numpy, whose idle OpenBLAS threads spin ~0.3 CPU-s per process; 4 is its shortest wait.
_os.environ.setdefault("OPENBLAS_THREAD_TIMEOUT", "4")

from fieldgraph.actors import Actor, Future
from fieldgraph.project import (
    Job,
    PermissionDenied,
    Project,
    RecipeConflict,
    Result,
    TableExistsError,
    TableHandle,
    VersionGone,
    project,
)

__all__ = [
    "Actor",
    "Future",
    "Job",
    "PermissionDenied",
    "Project",
    "RecipeConflict",
    "Result",
    "TableExistsError",
    "TableHandle",
    "VersionGone",
    "project",
]
