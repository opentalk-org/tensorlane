"""Robustness matrix (docs/tests.md): one bug class per test, from the MVP 1 hole hunt."""

import dataclasses
import re

import pytest

import fieldgraph as fg


@dataclasses.dataclass
class _TypingPoint:
    x: int
    y: float


_TYPING_CASES = {  # rows' values that a literal and an op's output must type alike
    "empty and full lists": [[], [1], [2, 3]],
    "empty and full dicts": [{}, {"k": 1}],
    "ints and floats": [1, 0.5, 2],
    "nulls first": [None, "a"],
    "records of mixed values": [{"a": 1, "b": [1]}, {"a": 2, "b": []}],
    "dataclasses": [_TypingPoint(1, 0.5), _TypingPoint(2, 1.0)],
}


def _typing_pick(i: list[int], case: str) -> list:
    return [_TYPING_CASES[case][x] for x in i]


@pytest.mark.parametrize("rows_per_call", [1, 1024])
@pytest.mark.parametrize("case", _TYPING_CASES)
def test_values_type_alike_as_literal_and_op_output(p, case, rows_per_call):
    values = _TYPING_CASES[case]
    literal = p.table("literal", [{"id": str(i), "v": v} for i, v in enumerate(values)])
    out = p.table("out", [{"id": str(i), "i": i} for i in range(len(values))])
    out["v"] = fg.op(_typing_pick, batch=fg.Batch(max_items=rows_per_call))(out.i, case)
    assert p.run(out.v).wait(60).status == "succeeded"
    types = [p.sql(f"SELECT v FROM {t}").to_arrow().schema.field("v").type for t in ("literal", "out")]
    assert types[0] == types[1], f"{case}: the same values type as {types[0]} and {types[1]}"
    assert p.get(literal.v) == p.get(out.v) == values


def _errors_short(xs: list[int]) -> list[int]:
    return xs[:-1]


def _errors_generator(xs: list[int]):
    return (x for x in xs)


_INTERNALS = re.compile(r"__fg_|\.cargo|fragment|NoneType")


@pytest.mark.parametrize(
    ("fn", "cause"),
    [
        (_errors_short, r"_errors_short returned \d+ values? for \d+ rows?"),
        (_errors_generator, r"_errors_generator returned a generator"),
    ],
)
def test_errors_name_the_cause_without_internals(p, capsys, fn, cause):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(4)])
    t["y"] = fg.op(fn, batch=fg.Batch(max_items=8))(t.x)
    job = p.run(t.y).wait(60)
    messages = [
        r["message"] for r in p.sql("SELECT message FROM fg.errors WHERE job = :j", {"j": job.id}).to_pylist()
    ]
    assert job.status == "failed" and messages, "the failed job records its cause"
    for text in [*messages, capsys.readouterr().err]:
        assert not _INTERNALS.search(text), text
    assert all(re.search(cause, m) for m in messages), messages
