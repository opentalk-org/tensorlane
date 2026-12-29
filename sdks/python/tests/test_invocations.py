"""Send compiler-shaped calls to a real Python process over the worker socket."""
import json

import pytest

from test_worker import leaf, response, schema, send, stream_batch, worker  # noqa: F401

import worker_graphs

OPS = """
from dataclasses import dataclass
from typing import Iterator


@dataclass
class Edge:
    src: int
    dst: int


@dataclass
class Embedding:
    vector: list[float]


def embed(x: int) -> Embedding:
    return Embedding([float(x), 2.5])


def edges(x: int) -> list[Edge]:
    return [Edge(1, 0), Edge(1, x)]


def tokens(x: int) -> list[int]:
    return list(range(x))


def batched(xs: list[int]) -> list[list[int]]:
    return [tokens(x) for x in xs]


def window(xs: list[int], sample: int) -> int:
    return sum(xs) + sample


def sampled(xs: list[int], value: int) -> list[int]:
    return [x + value for x in xs]


def iter_tokens(x: int) -> Iterator[int]:
    return iter(range(x))


def early_return(x: int) -> Iterator[int]:
    yield from range(x)
    return 999


def record_lengths(a: list[int], b: Iterator[int]) -> list[int]:
    return [len(a), len(list(b))]


def three(a: list[int], b: Iterator[int], c: list[int]) -> int:
    return sum(a)+sum(b)+sum(c)



def summarize(xs: list[int], ys: Iterator[int]) -> int:
    assert isinstance(xs, list) and iter(ys) is ys
    return sum(xs) - sum(ys)


def side(x: int, ys: list[int], z: int) -> int:
    if x == 1:
        side.first = ys
    assert isinstance(ys, list) and ys is side.first
    try:
        ys.append(99)
    except TypeError:
        pass
    else:
        raise AssertionError("writable broadcast")
    return x + sum(ys) + z


def source() -> list[int]:
    return [1, 2]


def vector(xs: list[int]) -> list[int]:
    return [x * 2 for x in xs]


def short(xs: list[int]) -> list[int]:
    return xs[1:]


def children(xs: list[int]) -> Iterator[tuple[int, int]]:
    for i, x in enumerate(xs):
        yield (i, x)


def invalid(xs: list[int]) -> Iterator[tuple[int, int]]:
    yield (len(xs), 42)


def across_frames(xs: list[int]) -> Iterator[tuple[int, int]]:
    yield (0, 7)
    for i in range(1023):
        yield (1, i)
    yield (0, 7)


def echo(xs: Iterator[int]) -> Iterator[int]:
    yield from xs


def duplicate(x: int) -> Iterator[int]:
    yield x
    yield x
"""


def argument(i, delivery, domain="row"):
    return {"Input": {"domain": domain, "delivery": delivery, "value": {"Slot": f"pos:{i}"}}}


def operation(tmp_path, name, args, shape="Map1To1", scope="Row", key=None, output=None):
    (tmp_path / "ops/invoke.py").write_text(OPS)
    op = leaf(name, {f"pos:{i}": arg for i, arg in enumerate(args)}, {"": schema(value="Int")}, shape)
    call = op["kind"]["Compute"]["call"]
    call.update(file="ops/invoke.py", scope=scope, key=[key] if isinstance(key, str) else key or [])
    if output:
        call["output"] = output
    return op


def dispatch_graph(worker, tmp_path, name):
    (tmp_path / "ops.py").write_text(worker_graphs.OPS)
    graph = worker_graphs.graphs()[name]["nodes"]
    op, = (node for node in graph.values() if "Compute" in node["kind"])
    columns, lengths = {}, {}
    for slot, binding in op["inputs"].items():
        rows = graph[binding["node"]]["kind"]["Input"]["Inline"]
        if binding["column"] is None:
            lengths[slot] = len(rows)
        else:
            columns[slot] = [json.loads(row[binding["column"]]) for row in rows]
    for values in columns.values():
        values.extend([None] * (max(lengths.values()) - len(values)))
    send(worker, op, columns, metadata={b"tl.lengths": json.dumps(lengths).encode()})


def test_compiled_fixed_batch_override_keeps_the_short_tail(worker, tmp_path):
    dispatch_graph(worker, tmp_path, "windows")
    for index, total in enumerate([15, 40, 23]):
        _, batch = response(worker)
        assert batch.schema.metadata[b"tl.window"] == str(index).encode()
        assert batch.column(0).to_pylist() == [total]
    assert response(worker) is None


def test_compiled_batch_expands_lists_per_parent(worker, tmp_path):
    dispatch_graph(worker, tmp_path, "tokens")
    for parent, words in enumerate([["a", "b"], [], ["c"]]):
        _, batch = response(worker)
        assert batch.schema.metadata[b"tl.parent"] == str(parent).encode()
        assert batch.column(0).to_pylist() == words
    assert response(worker) is None


def test_compiled_column_cogroup_executes_union_of_keys(worker, tmp_path):
    dispatch_graph(worker, tmp_path, "cogroup")
    for user, amount in [("A", 6.0), ("B", 9.0), ("C", -5.0)]:
        _, batch = response(worker)
        assert json.loads(batch.schema.metadata[b"tl.group"]) == [user]
        assert batch.to_pydict() == {"user_id": [user], "value": [amount]}
    assert response(worker) is None


@pytest.mark.parametrize("scope,expected", [
    ("Global", [135]),
    ({"Window": {"keys": 0, "count": 2}}, [27, 63, 45]),
    ({"Window": {"keys": 2, "count": 2}}, [36, 45, 18, 36]),
    ({"Ranks": {"count": 2, "assignment": "RoundRobinV1"}}, [81, 54]),
])
def test_aligned_collections(worker, tmp_path, scope, expected):
    args = [argument(0, "List", "group:0"), argument(1, "Iterator", "group:0")]
    op = operation(tmp_path, "summarize", args, "Reduce", scope)
    if isinstance(scope, dict) and scope.get("Window", {}).get("keys"):
        op["outputs"][""] = schema(user="Str", day="Int", value="Int")
    send(worker, op, {"pos:0": [10, 20, 30, 40, 50], "pos:1": [1, 2, 3, 4, 5],
                      "group:0.by:0": ["a", "a", "a", "b", "a"], "group:0.by:1": [1, 2, 1, 1, 1]})
    for result in expected:
        assert response(worker)[1].column("value").to_pylist() == [result]
    assert response(worker) is None


def test_side_inputs_are_sampled_outside_the_row_domain(worker, tmp_path):
    args = [argument(0, "Row"), argument(1, "Broadcast", "side:pos:1"), argument(2, "Latest", "side:pos:2")]
    op = operation(tmp_path, "side", args)
    send(worker, op, {"pos:0": [1, 2, None], "pos:1": [10, 20, 30], "pos:2": [9, 8, None]},
         metadata={b"tl.lengths": b'{"row":2,"side:pos:2":2}'})
    assert response(worker)[1].column(0).to_pylist() == [69, 70]
    assert response(worker) is None


def test_zero_input_list_return_expands(worker, tmp_path):
    op = operation(tmp_path, "source", [], "Source", "Once", output="List")
    send(worker, op)
    assert response(worker)[1].column(0).to_pylist() == [1, 2]
    assert response(worker) is None


def test_vector_alignment_and_parent_offset(worker, tmp_path):
    args = [argument(0, "Batch")]
    for name, shape in [("vector", "Map1To1"), ("children", "Expand1ToN")]:
        op = operation(tmp_path, name, args, shape, key="value" if name == "children" else None)
        op["hints"]["batch"] = "2"
        send(worker, op, {"pos:0": [3, 3, 4]})
        if shape == "Map1To1":
            assert response(worker)[1].column(0).to_pylist() == [6, 6]
            assert response(worker)[1].column(0).to_pylist() == [8]
        else:
            for parent, value in enumerate([3, 3, 4]):
                _, batch = response(worker)
                assert batch.schema.metadata[b"tl.parent"] == str(parent).encode()
                assert batch.column(0).to_pylist() == [value]
        assert response(worker) is None


@pytest.mark.parametrize("name,shape,error", [
    ("short", "Map1To1", "one result per input"),
    ("invalid", "Expand1ToN", "parent index"),
    ("duplicate", "Expand1ToN", "duplicate output identity"),
])
def test_invalid_emissions_fail(worker, tmp_path, name, shape, error):
    vector = name != "duplicate"
    key = "value" if shape == "Expand1ToN" else None
    op = operation(tmp_path, name, [argument(0, "Batch" if vector else "Row")], shape, key=key)
    if vector:
        op["hints"]["batch"] = "2"
    send(worker, op, {"pos:0": [1, 2]})
    if name == "duplicate":
        assert response(worker)[1].column(0).to_pylist() == [1]
    assert error in response(worker)


def test_key_checks_span_frames_but_reset_per_logical_window(worker, tmp_path):
    op = operation(tmp_path, "echo", [argument(0, "Iterator", "group:0")], "ManyToMany",
                   {"Window": {"keys": 0, "count": 2}}, key="value")
    send(worker, op, {"pos:0": [7, 8, 7, 9]})
    for i, expected in enumerate([[7, 8], [7, 9]]):
        batch = stream_batch(worker, 2)
        assert batch.schema.metadata[b"tl.window"] == str(i).encode()
        assert batch.column(0).to_pylist() == expected
    assert response(worker) is None

    op = operation(tmp_path, "across_frames", [argument(0, "Batch")], "Expand1ToN", key="value")
    op["hints"]["batch"] = "2"
    send(worker, op, {"pos:0": [1, 2]})
    assert response(worker)[1].num_rows == 1
    assert stream_batch(worker, 1023).column(0).to_pylist() == list(range(1023))
    assert "duplicate output identity" in response(worker)


@pytest.mark.parametrize("name,output,width", [
    ("tokens", "List", None),
    ("iter_tokens", "Iterator", None),
    ("early_return", "Iterator", None),
    ("batched", "List", 1),
    ("batched", "List", 2),
    ("batched", "List", 3),
])
def test_expansions_keep_parent_association_and_empty_children(worker, tmp_path, name, output, width):
    arg = argument(0, "Batch" if width else "Row")
    op = operation(tmp_path, name, [arg], "Expand1ToN", key="value", output=output)
    if width:
        op["hints"]["batch"] = str(width)
    send(worker, op, {"pos:0": [2, 0, 1]})
    for i, children in enumerate([[0, 1], [], [0]]):
        batch = stream_batch(worker, len(children))
        assert batch.schema.metadata[b"tl.parent"] == str(i).encode()
        assert batch.column(0).to_pylist() == children
        if not children:
            assert batch.schema.metadata[b"tl.done"] == b"1"
    assert response(worker) is None


def test_record_fields_never_expand_and_compound_keys_are_scoped(worker, tmp_path):
    op = operation(tmp_path, "embed", [argument(0, "Row")])
    op["outputs"][""] = schema(vector={"List": "Float"})
    send(worker, op, {"pos:0": [1, 2]})
    assert response(worker)[1].column(0).to_pylist() == [[1., 2.5], [2., 2.5]]
    assert response(worker) is None
    op = operation(tmp_path, "edges", [argument(0, "Row")], "Expand1ToN",
                   key=["src", "dst"], output="List")
    op["outputs"][""] = schema(src="Int", dst="Int")
    send(worker, op, {"pos:0": [1, 1]})
    for _ in range(2):
        assert response(worker)[1].column("dst").to_pylist() == [0, 1]
    assert response(worker) is None
    send(worker, op, {"pos:0": [0]})
    assert "duplicate output identity" in response(worker)


@pytest.mark.parametrize("name,error", [("short", "one result per input"), ("vector", "child list")])
def test_batched_expansion_checks_the_entire_envelope(worker, tmp_path, name, error):
    op = operation(tmp_path, name, [argument(0, "Batch")], "Expand1ToN", output="List")
    op["hints"]["batch"] = "2"
    send(worker, op, {"pos:0": [1, 2]})
    assert error in response(worker)


def test_live_sample_selection_fences_vector_boundaries(worker, tmp_path):
    op = operation(tmp_path, "sampled", [argument(0, "Batch"), argument(1, "Latest", "side:pos:1")])
    op["hints"]["batch"] = "4"
    send(worker, op, {"pos:0": [1, 2, 3, 4], "pos:1": [10, 20, None, None]},
         metadata={b"tl.lengths": b'{"side:pos:1":2}', b"tl.latest": b'{"side:pos:1":[0,0,1,1]}'})
    assert response(worker)[1].column(0).to_pylist() == [11, 12]
    assert response(worker)[1].column(0).to_pylist() == [23, 24]
    assert response(worker) is None


def test_window_has_one_latest_sample_per_logical_call(worker, tmp_path):
    args = [argument(0, "List", "group:0"), argument(1, "Latest", "side:pos:1")]
    op = operation(tmp_path, "window", args, "Reduce", {"Window": {"keys": 0, "count": 2}})
    columns = {"pos:0": [1, 2, 3, 4], "pos:1": [10, 20, None, None]}
    meta = {b"tl.lengths": b'{"side:pos:1":2}', b"tl.latest": b'{"side:pos:1":[0,1]}'}
    send(worker, op, columns, metadata=meta)
    assert response(worker)[1].column(0).to_pylist() == [13]
    assert response(worker)[1].column(0).to_pylist() == [27]
    assert response(worker) is None
    meta[b"tl.latest"] = b'{"side:pos:1":[]}'
    send(worker, op, columns, metadata=meta)
    assert "missing latest selection" in response(worker)


def test_empty_global_and_cogroup_lengths_are_independent(worker, tmp_path):
    args = [argument(0, "List", "group:0"), argument(1, "Iterator", "group:1")]
    op = operation(tmp_path, "record_lengths", args, "ManyToMany", "Global", output="List")
    send(worker, op, {"pos:0": [], "pos:1": []})
    assert response(worker)[1].column(0).to_pylist() == [0, 0]
    assert response(worker) is None
    op["kind"]["Compute"]["call"]["scope"] = {"Keyed": {"keys": 1}}
    op["outputs"][""] = schema(user="Int", value="Int")
    send(worker, op, {"pos:0": [1, 2, None], "pos:1": [3, 4, 5],
                      "group:0.by:0": [7, 7, None], "group:1.by:0": [7, 7, 7]},
         metadata={b"tl.lengths": b'{"group:0":2}'})
    assert response(worker)[1].to_pydict() == {"user": [7, 7], "value": [2, 3]}
    assert response(worker) is None


def test_three_way_composite_cogroup_with_missing_middle(worker, tmp_path):
    args = [argument(i, mode, f"group:{i}") for i, mode in enumerate(["List", "Iterator", "List"])]
    op = operation(tmp_path, "three", args, "Reduce", {"Keyed": {"keys": 2}})
    op["outputs"][""] = schema(user="Str", day="Int", value="Int")
    columns = {"pos:0": [10], "pos:1": [2], "pos:2": [7]}
    for i, day in enumerate([1, 2, 1]):
        columns[f"group:{i}.by:0"] = ["A"]
        columns[f"group:{i}.by:1"] = [day]
    send(worker, op, columns)
    for day, expected in [(1, 17), (2, 2)]:
        _, batch = response(worker)
        assert json.loads(batch.schema.metadata[b"tl.group"]) == ["A", day]
        assert batch.to_pydict() == {"user": ["A"], "day": [day], "value": [expected]}
    assert response(worker) is None


def test_ranks_include_empty_partitions_and_require_known_assignment(worker, tmp_path):
    args = [argument(0, "List", "group:0"), argument(1, "Iterator", "group:0")]
    scope = {"Ranks": {"count": 3, "assignment": "RoundRobinV1"}}
    op = operation(tmp_path, "summarize", args, "Reduce", scope)
    send(worker, op, {"pos:0": [10, 20], "pos:1": [1, 2]})
    for i, expected in enumerate([9, 18, 0]):
        _, batch = response(worker)
        assert batch.schema.metadata[b"tl.rank"] == str(i).encode()
        assert batch.column(0).to_pylist() == [expected]
    assert response(worker) is None
    scope["Ranks"]["assignment"] = "unknown"
    send(worker, op, {"pos:0": [10], "pos:1": [1]})
    assert "unsupported rank assignment" in response(worker)


def test_empty_latest_and_null_group_keys_are_rejected(worker, tmp_path):
    args = [argument(0, "List", "group:0"), argument(1, "Latest", "side:pos:1")]
    op = operation(tmp_path, "window", args, "Reduce", {"Keyed": {"keys": 1}})
    columns = {"pos:0": [1], "pos:1": [10], "group:0.by:0": ["a"]}
    send(worker, op, columns, metadata={b"tl.lengths": b'{"side:pos:1":0}'})
    assert "missing or invalid Latest" in response(worker)
    columns["group:0.by:0"] = [None]
    send(worker, op, columns)
    assert "null grouping key" in response(worker)
