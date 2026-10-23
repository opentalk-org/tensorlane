"""Fieldgraph: a streaming dataflow of ordered, versioned tables (see docs/design.md).

The public surface is exactly `__init__.pyi`.
"""

from fieldgraph._native import PermissionDenied, RecipeConflict, VersionGone
from fieldgraph.graph.ops import Batch, Op, graph, op, secret
from fieldgraph.graph.refs import Column, Table, Value
from fieldgraph.project import Job, Project, Result, project
from fieldgraph.streaming import Actor, Future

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


def __dir__() -> list[str]:
    # Importing a feature subpackage (`fieldgraph.cache`, ...) binds it on this module.
    return __all__
