"""An actor handles its calls in source order."""
from sdk_project import pipeline
from sdk_retry import invoke

TOTAL = """
class Total:
    def __init__(self) -> None:
        self.sum = 0

    def __call__(self, x: int, more: int = 0) -> int:
        self.sum += x + more
        return self.sum

def tenfold(x: int) -> int:
    return x * 10
"""


def values(repo, table, column="value"):
    rows = invoke(repo, "sql", f'SELECT {column} FROM "flow.tlane:{table}" ORDER BY _pos')
    return [row[column] for row in rows]


def test_actor_calls_keep_source_order_when_the_first_one_waits(repo):
    # The first call of each actor reads a table that is declared later. The
    # second was ready before it and used to run first.
    (repo / "tail.tlane").write_text("let big = [100, 200]\n")
    pipeline(repo, """
import "tail.tlane" as tail
from "leaf.py" import Total, tenfold
deterministic actor far = Total()
deterministic actor near = Total()
deterministic actor back = Total()
deterministic actor both = Total()
let small = [1, 2]
let far_first = far(tail.big.value)
let far_second = far(small.value)
let near_first = near(later.value)
let near_second = near(small.value)
let later = tenfold(small.value)
let back_first = back(back_second.value)
let back_second = back(small.value)
let both_first = both(both_second.value, later.value)
let both_second = both(small.value)
let both_third = both(small.value)
""", TOTAL)
    assert invoke(repo, "run", "flow.tlane")["status"] == "succeeded"
    assert values(repo, "far_first") == [100, 300]
    assert values(repo, "far_second") == [301, 303]
    assert values(repo, "near_first") == [10, 30]
    assert values(repo, "near_second") == [31, 33]
    # A call that reads the result of a later one has to follow it.
    assert values(repo, "back_second") == [1, 3]
    assert values(repo, "back_first") == [4, 7]
    # It also waits for a later table. The third call still comes after it.
    assert values(repo, "both_second") == [1, 3]
    assert values(repo, "both_first") == [14, 37]
    assert values(repo, "both_third") == [38, 40]


def test_actor_columns_keep_source_order(repo):
    pipeline(repo, """
from "leaf.py" import Total, tenfold
deterministic actor sums = Total()
let small = [1, 2]
let wide = small extend {
    first = sums(wide.later)
    second = sums(wide.value)
    later = tenfold(wide.value)
}
""", TOTAL)
    assert invoke(repo, "run", "flow.tlane")["status"] == "succeeded"
    assert values(repo, "wide", "first") == [10, 30]
    assert values(repo, "wide", "second") == [31, 33]
