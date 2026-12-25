"""Edits on aligned tuple ports must preserve each port's row identities."""

from sdk_project import pipeline, repo
from sdk_retry import invoke


def test_paired_key_identity_survives_equal_map_values(repo):
    """The keys on the second port run in reverse, even when both maps return zero."""
    ops = repo / "ops"
    ops.mkdir()
    (ops / "defs.py").write_text("""
from ._types import Item

def pair(x: int) -> list[tuple[Item,Item]]:
    return [(Item(step=i), Item(step=3-i)) for i in [1, 2]]

def zero(x: int) -> int:
    return 0

def join(x: int, y: int) -> int:
    return x*10+y
""")
    pipeline(repo, """
from "ops/defs.py" import pair, zero, join
type Item { step:int }
let data = [11,12]
let (a,b) = pair(data.value, @key="step")
let first = zero(a.step)
let second = zero(b.step)
let combined = join(a.step,b.step)
""")
    run = ("run", "flow.tlane", "first", "second", "combined")
    assert invoke(repo, *run)["status"] == "succeeded"

    def values(table, column):
        return invoke(repo, "sql", f'select _id,{column} from "flow.tlane:{table}" order by _pos')

    expected = []
    for port, output, steps in [("a", "first", [1, 2, 1, 2]), ("b", "second", [2, 1, 2, 1])]:
        rows = values(port, "step")
        assert [row["step"] for row in rows] == steps
        zeros = [{"_id": row["_id"], "value": 0} for row in rows]
        assert values(output, "value") == zeros
        expected.append(zeros)
    assert expected[0] != expected[1]
    assert [row["value"] for row in values("combined", "value")] == [12, 21, 12, 21]
    assert invoke(repo, *run)["leases"] == 0


def test_paired_key_edit_reuses_unchanged_port(repo):
    import tensorlane as tl

    (repo / "ops").mkdir()
    (repo / "ops/defs.py").write_text("""
from ._types import Item

def pair(mode: int) -> list[tuple[Item,Item]]:
    return [(Item(step=i,v=0), Item(step=3-i if mode else i,v=0)) for i in [1,2]]

def zero(v: int) -> int:
    return 0
""")
    pipeline(repo, """
from "ops/defs.py" import pair, zero
type Item { step:int, v:int }
external data: { key id:int, mode:int }
let (a,b) = pair(data.mode, @key="step")
let first = zero(a.v)
let second = zero(b.v)
""")
    source = tl.connect(repo).table("flow.tlane:data")
    source.append([dict(id=i, mode=0) for i in (1, 2)])
    args = ("run", "flow.tlane", "first", "second")
    assert invoke(repo, *args)["leases"] == 3

    def ids(name):
        sql = f'select _id from "flow.tlane:{name}" order by _pos'
        return [r["_id"] for r in invoke(repo, "sql", sql)]

    base = ids("a")
    assert base == ids("first") == ids("second") == ids("b")
    source.upsert(dict(id=1, mode=1))
    result = invoke(repo, *args)
    assert base == ids("first") == ids("a")
    assert [base[1], base[0], *base[2:]] == ids("second") == ids("b")
    assert result["leases"] == 2, "unchanged left port ran again"
    assert invoke(repo, *args)["leases"] == 0


def test_paired_filter_and_extension(repo):
    import tensorlane as tl
    from sdk_project import kill_isolated_host

    (repo / "ops").mkdir()
    (repo / "ops/defs.py").write_text("""
from ._types import Item

def pair(id: int, flip: int) -> list[tuple[Item, Item]]:
    if id == 12:
        return []
    order = [2, 1] if flip else [1, 2]
    return [(Item(v=id*10+i, k=i), Item(v=id*20+j, k=j)) for i, j in enumerate(order, 1)]

def pack(x: int, y: int) -> int:
    return x * 1000 + y

def carry(x: int) -> int:
    return x + 29
""")
    pipeline(repo, """
from "ops/defs.py" import pair, pack, carry
type Item { v:int, k:int }
external data: { key id:int, flip:int }
let (a,b) = pair(data.id, data.flip, @key="k")
let selected = sql`select v,k from ${b} where k=1`
let ab = pack(a.v, selected.v)
let ba = pack(selected.v, a.v)
let extended = a extend { extra = carry(b.v) }
let observed = sql`select v,k,extra from ${extended}`
""")
    source = tl.connect(repo).table("flow.tlane:data")
    source.append([dict(id=i, flip=0) for i in (11, 12, 13)])
    args = ("run", "flow.tlane", "ab", "ba", "observed")

    def read(name, fields="value"):
        sql = f'select _id,_pos,{fields} from "flow.tlane:{name}" order by _pos'
        return invoke(repo, "sql", sql)

    left = [111, 112, 131, 132]
    ids = {}
    for parent, right, positions in [
        (None, [221, 222, 261, 262], [0, 2]),
        (11, [222, 221, 261, 262], [1, 2]),
        (13, [222, 221, 262, 261], [1, 3]),
    ]:
        if parent:
            source.upsert(dict(id=parent, flip=1))
        assert invoke(repo, *args)["status"] == "succeeded"
        for name, values in (("a", left), ("b", right)):
            rows = read(name, "v,k")
            assert len({r["_id"] for r in rows}) == 4
            for i, value in enumerate(values):
                rid = ids.setdefault(value, rows[i]["_id"])
                assert rows[i] == dict(_id=rid, _pos=i, v=value, k=value % 10)

        assert read("selected", "v,k") == [
            dict(_id=ids[right[i]], _pos=i, v=right[i], k=1) for i in positions
        ]
        for table, first, second in (("ab", left, right), ("ba", right, left)):
            assert read(table) == [
                dict(_id=ids[right[i]], _pos=i, value=first[i] * 1000 + second[i]) for i in positions
            ]
        expected = [
            dict(_id=ids[v], _pos=i, v=v, k=v % 10, extra=right[i] + 29) for i, v in enumerate(left)
        ]
        assert read("extended", "v,k,extra") == read("observed", "v,k,extra") == expected
        kill_isolated_host(repo)
        hit = invoke(repo, *args)
        assert hit["leases"] == hit["completed_rows"] == 0
        assert read("observed", "v,k,extra") == expected
