"""Fieldgraph: ordered, versioned tables; Python and SQL ops; a per-cell cache. API: __init__.pyi."""

import os as _os

# pyarrow's bundled jemalloc is built with `background_thread:true`: threads that never exit.
_os.environ.setdefault("JE_ARROW_MALLOC_CONF", "background_thread:false")
# pyarrow loads numpy, whose idle OpenBLAS threads spin ~0.3 CPU-s per process; 4 is its shortest wait.
_os.environ.setdefault("OPENBLAS_THREAD_TIMEOUT", "4")

from fieldgraph.actors import Actor, Future
from fieldgraph.bind import Batch, Column, Op, Table, Value, op, secret
from fieldgraph.handles import Job, Result
from fieldgraph.ir import graph
from fieldgraph.project import PermissionDenied, Project, RecipeConflict, VersionGone, project

__all__ = [
    "Actor",
    "Batch",
    "Column",
    "Future",
    "Job",
    "Op",
    "PermissionDenied",
    "Project",
    "RecipeConflict",
    "Result",
    "Table",
    "Value",
    "VersionGone",
    "graph",
    "op",
    "project",
    "secret",
]
