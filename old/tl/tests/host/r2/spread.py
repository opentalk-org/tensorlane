"""A row-local op below a spread on object storage: the spread stores nothing
of its own, a cached rerun makes no request, and a new or reordered writer
uploads nothing for the others."""

from wire import count

FLOW = """
from "leaf.py" import score, total
external a: { key id:int, x:int }
external b: { key id:int, x:int }
external c: { key id:int, x:int }
let u = %s
let scored = u extend { s = score(scored.x) }
let sum = total(scored.s group all)
"""
LEAF = """
def score(x: int) -> int:
    return x * 10

def total(xs: list[int]) -> int:
    return sum(xs)
"""
TARGETS = ("run", "flow.tlane", "scored", "sum")
ROWS = ("sql", 'SELECT x, s FROM "flow.tlane:scored" ORDER BY _pos')


def spread(wire, project, report=None):
    """`report` receives (phase, requests, run) for measurements."""
    with project(wire) as p:
        def flow(writers):
            (p.checkout / "flow.tlane").write_text(FLOW % writers)
            p.bare("spread check", "check", "--codegen", "--update-lock")

        def run(phase, rows):
            data, state = p.cli("spread " + phase, *TARGETS)
            p.succeeded(state, hit=not rows)
            assert state["completed_rows"] == rows, (phase, state)
            if report:
                report(phase, data, state)
            return data

        def cached(phase):
            state = p.bare("spread " + phase, *TARGETS)
            p.succeeded(state, hit=True)

        (p.checkout / "leaf.py").write_text(LEAF)
        flow("[...a, ...b]")
        for i, name in enumerate("abc"):
            rows = "".join('{"id":%d,"x":%d}\n' % (n, n) for n in range(4 * i, 4 * i + 4))
            p.cli("spread seed", "edit", f"flow.tlane:{name}", "append", stdin=rows.encode())
        # Eight scores and the sum: the spread itself has no rows to complete.
        count(run("cold", 9), put=3)
        cached("warm")
        p.stop()
        cached("restart")
        # The new writer's four scores and the sum: nothing for a or b.
        flow("[...a, ...b, ...c]")
        added = run("add writer", 5)
        assert sum(r["method"] == "PUT" for r in added) == 2
        cached("added warm")
        # A reorder only sums again, from local scores, to a value already stored.
        flow("[...c, ...a, ...b]")
        assert run("reorder", 1) == []
        p.stop()
        cached("reordered restart")
        _, rows = p.cli("spread rows", *ROWS)
        assert [(r["x"], r["s"]) for r in rows] == [(x, x * 10) for x in (8, 9, 10, 11, *range(8))]
