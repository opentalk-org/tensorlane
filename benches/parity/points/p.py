"""P: the Python-parity fixture of docs/requirements.md "Python parity" (lines 261-276).

Two pure functions on one known immutable stored input, one worker, warm metadata and
connections, empty payload caches on cold runs. Budgets are the documented target R2 budgets;
HEAD and LIST must be zero. The script GETs the input, applies the same two functions per row
with an in-memory intermediate and PUTs one result."""

from .base import Point, add

ROWS = 10_000
SOURCE = "docs/requirements.md:261-271"

GEN = """def numbers(n: int) -> list[int]:
    return [(i * 2654435761) % 1000003 for i in range(n)]
"""

LEAF = """def scale(x: int, salt: int) -> int:
    return x * 3 + salt


def shift(x: int) -> int:
    return x - 1
"""


def flow(stored_mid: bool):
    prefix = "store" if stored_mid else "temp"
    def files(salt: int) -> dict:
        return {
            "gen.py": GEN,
            "leaf.py": LEAF,
            "flow.tlane": (
                'from "gen.py" import numbers\n'
                'from "leaf.py" import scale, shift\n'
                f"let input = numbers({ROWS})\n"
                f"{prefix} let mid = scale(input.value, salt = {salt})\n"
                "let out = shift(mid.value)\n"
                'tune * { replicas = 1 }\n'
            ),
        }
    return files


COMMON = dict(
    family="P", seeds=["flow.tlane:input", "flow.tlane:out"], target="flow.tlane:out", table="flow.tlane:out",
    columns={"value": "num"}, py_setup=("p", "setup", {"rows": ROWS}), py_job=("p", "fixture", {}),
    budget_source=SOURCE, min_pairs=10, max_pairs=20, deps=False,
)

add(
    Point(id="P1", title="parity fixture, temp intermediate, cold @0ms", profile="0ms", files=flow(False),
          budget={"GET": 1, "PUT": 1}, **COMMON),
    Point(id="P2", title="parity fixture, temp intermediate, cold @200ms", files=flow(False), rtt_pair="P1",
          budget={"GET": 1, "PUT": 1}, **COMMON),
    Point(id="P3", title="parity fixture, cold @150ms (reference-suite RTT)", profile="150ms", files=flow(False),
          rtt_pair="P1", budget={"GET": 1, "PUT": 1}, **COMMON),
    Point(id="P4", title="parity fixture, two stored results, cold @200ms", files=flow(True),
          budget={"GET": 1, "PUT": 2}, **COMMON),
    Point(id="P5", title="parity fixture, fully cached @200ms", files=flow(False), mode="warm",
          budget={}, **COMMON),
    Point(id="P6", title="parity fixture, cold client downloads the cached result @200ms", files=flow(False),
          mode="client", query='SELECT value FROM "flow.tlane:out"', budget={"GET": 1},
          **{**COMMON, "py_job": ("p", "download", {})}),
)
