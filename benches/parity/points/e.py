"""E: reuse paths the reference suite lacks. Each trial makes one kind of change; Tensorlane
should recompute only what the change affects, the bare script recomputes everything, and the
equivalent-guarantees script (a sqlite value index, reported only) shows the cost of the same
reuse written by hand."""

from .b import LEAF as WORK
from .base import Point, add
from .common import flow

EXPLODE = '''from ops._types import Item


def explode(x: int, n: int, salt: int) -> list[Item]:
    return [Item(pos=j, v=x * n + j + salt) for j in range(n)]
'''

HEAD = 'from "ops/gen.py" import numbers, edited\nfrom "ops/leaf.py" import work, shift\n'
OPS = {"ops/leaf.py": WORK}
NUM = {"value": "num"}


def edit_input(rows: int, delta_of_salt=lambda salt: salt, rows_of_salt=None):
    """py_hook: the script's input gets the same change Tensorlane's generator makes (untimed)."""
    def hook(lab, p, salt):
        n = rows_of_salt(salt) if rows_of_salt else rows
        lab.runner.job(("e", "edited", {"rows": n, "delta": delta_of_salt(salt)}))
    return hook


def point(id, title, files, job, rows, columns=NUM, **extra):
    return Point(id=id, family="E", title=title, files=files, seeds=["flow.tlane:out"], target="flow.tlane:out",
                 table="flow.tlane:out", columns=columns, py_setup=("e", "edited", {"rows": rows, "delta": 0}),
                 py_job=("e",) + job, **extra)


def literal(salt: int) -> dict:
    rows = ", ".join(f'{{x: {(i * 2654435761) % 1000003}, note: "n{salt}"}}' for i in range(1000))
    return flow(f'from "ops/leaf.py" import work\nlet items = [{rows}]\nlet out = work(items.x, salt = 0)\n', OPS)(salt)


def appended(salt: int) -> dict:
    return flow(HEAD + f"store let input = numbers({100_000 + salt})\nlet out = work(input.value, salt = 0)\n",
                OPS)(salt)


def moved(salt: int) -> dict:
    """The same function in a module whose path changes every trial."""
    body = (f'from "ops/gen.py" import numbers\nfrom "ops/leaf{salt}.py" import work\n'
            "store let input = numbers(100000)\nlet out = work(input.value, salt = 0)\n")
    return flow(body, {f"ops/leaf{salt}.py": WORK})(salt)


def code_fix(salt: int) -> dict:
    """A real code change with equal output: the downstream stage must be reused."""
    fixed = WORK.replace("    return h\n", f"    return h + 0 * {salt}\n", 1)
    body = HEAD + "store let input = numbers(100000)\nlet mid = work(input.value, salt = 0)\nlet out = shift(mid.value, salt = 1)\n"
    return flow(body, {"ops/leaf.py": fixed})(salt)


add(
    point("E1", "1 changed row in 1M rows, ~10 us/row map",
          flow(HEAD + "store let input = edited(1000000, {salt})\nlet out = work(input.value, salt = 0)\n", OPS),
          ("rerun", {}), 1_000_000, py_hook=edit_input(1_000_000), guarantees_job=("e", "indexed", {}),
          min_pairs=4, max_pairs=8),
    point("E2", "code fix with equal output (100k rows, two stages)", code_fix, ("fix", {}), 100_000,
          guarantees_job=("e", "fix_indexed", {})),
    point("E3", "unused literal column edited (1,000-row literal)", literal, ("literal", {}), 1000),
    point("E4", "append 1 row to 100k rows", appended, ("rerun", {}), 100_000,
          py_hook=edit_input(0, lambda salt: 0, lambda salt: 100_000 + salt), guarantees_job=("e", "indexed", {})),
    point("E5", "module file moved, function unchanged (100k rows)", moved, ("rerun", {}), 100_000),
    point("E6", "full hit after loss of disposable local state: 0 object requests",
          flow(HEAD + "store let input = numbers(10000)\nlet out = work(input.value, salt = 0)\n", OPS),
          ("rerun", {}), 10_000, mode="warm", budget={}, budget_source="docs/requirements.md:214",
          hook=lambda lab, p, salt: lab.project.clear_residency()),
    point("E7", "1 of 10k parents changed under a 1->10 @key expansion",
          flow('type Item { pos: int, v: int }\nfrom "ops/gen.py" import edited\nfrom "ops/explode.py" import explode\n'
               'store let input = edited(10000, {salt})\nlet out = explode(input.value, n = 10, salt = 0, @key="pos")\n',
               {"ops/explode.py": EXPLODE}),
          ("explode", {}), 10_000, columns={"v": "num", "pos": "num"}, py_hook=edit_input(10_000)),
)
