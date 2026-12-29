"""Output routing over the worker's Arrow socket, using declared graph ports."""
import pytest

from test_invocations import argument, dispatch_graph
from test_worker import leaf, response, schema, send, worker  # noqa: F401


OPS = """
from typing import Iterator
from dataclasses import dataclass

@dataclass
class A:
    id: int

@dataclass
class B:
    id: int

Event = B | A

def choose(x: int) -> Event:
    return B(x) if x % 2 else A(x)

def alternatives(x: int) -> list[A | B]:
    return [A(x), B(x), A(x + 1)]

def stream_events(x: int) -> Iterator[Event]:
    yield A(x)
    yield B(x)

def duplicated(x: int) -> Iterator[A | B]:
    yield A(x)
    yield B(x)
    yield A(x)

def pairs(x: int) -> list[tuple[int, int]]:
    return [(x, x), (x + 1, x + 1)]

def stream_pairs(x: int) -> Iterator[tuple[int, int]]:
    yield from pairs(x)

def pair_arg(pair: tuple[int, str]) -> str:
    return str(pair[0]) + pair[1]

def invalid(x: int) -> tuple[list[int], list[int]]:
    return [x], x
"""


def operation(tmp_path, name, delivery, ports, shape="Expand1ToN"):
    (tmp_path / "ops/test.py").write_text(OPS)
    op = leaf(name, {"pos:0": argument(0, "Row")}, ports, shape)
    op["kind"]["Compute"]["call"]["output"] = delivery
    return op


def frames(worker):
    while (frame := response(worker)) is not None:
        assert isinstance(frame, tuple), frame
        port, batch = frame
        yield port, batch.schema.metadata.get(b"tl.parent"), batch.to_pydict()


@pytest.mark.parametrize("name,delivery", [("pairs", "List"), ("stream_pairs", "Iterator")])
def test_aligned_pair_ports_can_use_the_same_keys(worker, tmp_path, name, delivery):
    op = operation(tmp_path, name, delivery, {str(i): schema(value="Int") for i in range(2)})
    op["kind"]["Compute"]["call"]["key"] = ["value"]
    send(worker, op, {"pos:0": [1, 1]})
    assert list(frames(worker)) == [
        (port, parent, {"value": values})
        for parent in (b"0", b"1")
        for values in ([[1], [2]] if delivery == "Iterator" else [[1, 2]])
        for port in ("0", "1")
    ]


def test_independent_lists_carry_group_key_and_include_empty_legs(worker, tmp_path):
    dispatch_graph(worker, tmp_path, "ports")
    assert list(frames(worker)) == [
        ("0", None, {"user": ["a", "a"], "value": [1, 3]}),
        ("1", None, {"user": ["a"], "value": [2]}),
        ("0", None, {"user": [], "value": []}),
        ("1", None, {"user": ["b"], "value": [4]}),
    ]


def test_invalid_independent_list_contract(worker, tmp_path):
    op = operation(tmp_path, "invalid", "Independent", {str(i): schema(value="Int") for i in range(2)})
    send(worker, op, {"pos:0": [1]})
    assert "tuple of lists" in response(worker)


def test_one_alternative_preserves_parent(worker, tmp_path):
    op = operation(tmp_path, "choose", "Single", {p: schema(id="Int") for p in "AB"}, "Map1To1")
    send(worker, op, {"pos:0": [5, 6, 7]})
    assert list(frames(worker)) == [
        ("B", b"0", {"id": [5]}), ("A", b"1", {"id": [6]}), ("B", b"2", {"id": [7]})
    ]


@pytest.mark.parametrize("name,delivery", [
    ("alternatives", "List"), ("stream_events", "Iterator"), ("duplicated", "Iterator"),
])
def test_union_ports_and_duplicate_identity(worker, tmp_path, name, delivery):
    op = operation(tmp_path, name, delivery, {p: schema(id="Int") for p in "BA"})
    op["kind"]["Compute"]["call"]["key"] = ["id"]
    send(worker, op, {"pos:0": [3]})
    if name == "duplicated":
        for port in ("A", "B"):
            actual, batch = response(worker)
            assert actual == port and batch.to_pydict() == {"id": [3]}
        assert "duplicate output identity" in response(worker)
        return
    assert list(frames(worker)) == [
        ("A", b"0", {"id": [3, 4] if name == "alternatives" else [3]}), ("B", b"0", {"id": [3]})
    ]


def test_explicit_pair_input(worker, tmp_path):
    op = operation(tmp_path, "pair_arg", "Single", {"": schema(value="Str")}, "Map1To1")
    op["kind"]["Compute"]["call"]["args"]["pos:0"] = {"Tuple": [argument(0, "Row"), argument(1, "Row")]}
    send(worker, op, {"pos:0": [1, 2], "pos:1": ["a", "b"]})
    assert list(frames(worker)) == [("", None, {"value": ["1a", "2b"]})]


def test_guaranteed_scalar_has_one_shared_row(worker, tmp_path):
    op = operation(tmp_path, "combine", "Single", {"": schema(value="Int")}, "Map1To1")
    (tmp_path / "ops/test.py").write_text("""
def combine(x: int, n: int) -> int:
    return x+n
""")
    op["kind"]["Compute"]["call"]["args"]["pos:1"] = argument(1, "Value", "side:pos:1")
    send(worker, op, {"pos:0": [1, 2], "pos:1": [42, None]},
         metadata={b"tl.lengths": b'{"side:pos:1":1}'})
    assert list(frames(worker)) == [("", None, {"value": [43, 44]})]
    send(worker, op, {"pos:0": [1, 2], "pos:1": [42, 43]})
    assert "invalid Value input" in response(worker)


def test_scoped_union_preserves_interleaved_occurrences(worker, tmp_path):
    op = operation(tmp_path, "alternatives", "List", {p: schema(id="Int") for p in "BA"})
    send(worker, op, {"pos:0": [3]}, metadata={b"tl.scoped": b"1"})
    assert list(frames(worker)) == [
        ("A", b"0", {"id": [3]}), ("B", b"0", {"id": [3]}), ("A", b"0", {"id": [4]})
    ]
