"""Fieldgraph: slim Thin Client SDK and Worker Runtime. API: docs/api/fieldgraph.pyi."""

import os as _os

# pyarrow's bundled jemalloc is built with `background_thread:true`: threads that never exit.
_os.environ.setdefault("JE_ARROW_MALLOC_CONF", "background_thread:false")
# pyarrow loads numpy, whose idle OpenBLAS threads spin ~0.3 CPU-s per process; 4 is its shortest wait.
_os.environ.setdefault("OPENBLAS_THREAD_TIMEOUT", "4")

_EXPORTS = {
    "Actor": "fieldgraph.actors",
    "Future": "fieldgraph.actors",
    "Job": "fieldgraph.project",
    "PermissionDenied": "fieldgraph.project",
    "Project": "fieldgraph.project",
    "RecipeConflict": "fieldgraph.project",
    "Result": "fieldgraph.project",
    "TableExistsError": "fieldgraph.project",
    "VersionGone": "fieldgraph.project",
    "project": "fieldgraph.project",
}


def __getattr__(name: str):
    mod = _EXPORTS.get(name)
    if mod is None:
        raise AttributeError(f"module 'fieldgraph' has no attribute {name!r}")
    import importlib

    m = importlib.import_module(mod)
    if mod == "fieldgraph.project":
        globals()["project"] = m.project
    val = getattr(m, name)
    globals()[name] = val
    return val


__all__ = list(_EXPORTS)
