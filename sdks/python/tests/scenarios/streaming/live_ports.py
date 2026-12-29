"""Each port reaches its own consumer before the producer closes."""
import socket

import pytest

from sdk_project import pipeline, repo
from sdk_retry import invoke


@pytest.mark.parametrize("kind", ["direct", "chain", "cancel", "late", "temp"])
def test_open_ports(repo, kind):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(4)
        temp = "temp " if kind == "temp" else ""
        stage = "let (xs, ys) = pairs()" if kind == "direct" else f"""{temp}let raw = source()
{temp}let (xs, ys) = split(raw.value group all)"""
        pipeline(repo, f"""
from "leaf.py" import source, pairs, split, total
{stage}
let answer_x = total(xs.value group all)
let answer_y = total(ys.value group all)
""", f"""
from collections.abc import Iterator
import socket
gate = {control.getsockname()!r}

def source() -> Iterator[int]:
    yield 11
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as link:
        link.settimeout(12)
        link.sendto(b"holding", gate)
        if link.recv(8) != b"go":
            raise RuntimeError("controlled failure after first pair")
    yield 12

def pairs() -> Iterator[tuple[int,int]]:
    yield from split(source())

def split(rows: Iterator[int]) -> Iterator[tuple[int,int]]:
    for x in rows:
        yield (x, x+90)

def total(rows: Iterator[int]) -> int:
    first = next(rows)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as link:
        link.sendto(str(first).encode(), gate)
    return first + sum(rows)
""")
        run = ("run", "flow.tlane", "answer_x", "answer_y")
        rid = invoke(repo, *run, "--detach")["run_id"]
        signals = {}
        try:
            for _ in range(3):
                tag, peer = control.recvfrom(32)
                signals[tag] = peer
            assert set(signals) == {b"holding", b"11", b"101"}
            status = invoke(repo, "status", rid, "--workers")
            assert status["leases"] == sum(status["workers"].values()) == 3 + (kind != "direct")
            assert invoke(repo, "branch") == []
            if kind == "cancel":
                assert invoke(repo, "cancel", rid)["cancelled"]
        except TimeoutError:
            pytest.fail(str((signals, invoke(repo, "status", rid, "--workers"))))
        finally:
            if b"holding" in signals and kind != "cancel":
                control.sendto(b"fail" if kind == "late" else b"go", signals[b"holding"])
        done = invoke(repo, "wait", rid, status=int(kind in ("cancel", "late")))
        if kind in ("cancel", "late"):
            assert invoke(repo, "branch") == []
            assert done["completed_rows"] == 0
            assert done["status"] == ("cancelled" if kind == "cancel" else "failed")
            return
    assert done["status"] == "succeeded", done
    for name, result in [("answer_x", 23), ("answer_y", 203)]:
        assert invoke(repo, "sql", f'select * from "flow.tlane:{name}"') == [{"value": result}]
    hit = invoke(repo, *run)
    assert hit["leases"] == hit["completed_rows"] == 0

def inspect(repo, name, columns, *store):
    rows = invoke(repo, *store, "sql", f'select _id,_pos,{columns} from "flow.tlane:{name}" order by _pos')
    assert [r["_pos"] for r in rows] == list(range(len(rows)))
    assert len({r["_id"] for r in rows}) == len(rows)
    return rows


@pytest.mark.parametrize("kind", ["direct", "empty", "all_empty", "reverse", "rows", "sql", "joint", "unused"])
def test_open_routes(repo, kind):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(4)
        angles = "let answer_x = total(xs.x group all)\nlet answer_y = total(ys.y group all)"
        targets = ["answer_x", "answer_y"]
        if kind == "reverse":
            angles = "let answer = reverse(xs.x, ys.y cogroup all)"
            targets = ["answer"]
        if kind == "unused":
            angles = "let answer_y = total(ys.y group all)"
            targets = ["answer_y"]
        if kind == "rows":
            angles = "let answer_x = double(xs.x)\nlet answer_y = double(ys.y)"
        if kind in ("sql", "joint"):
            angles = """
let px = sql`select x as value from ${xs} where x <> 99`
let py = sql`select y as value from ${ys} where y <> 99`
let answer_x = total(px.value group all)
let answer_y = total(py.value group all)
"""
            if kind == "joint":
                targets = ["answer"]
                angles = angles.split("let answer_x")[0] + "let answer = joint(px.value,py.value cogroup all)"
        (repo / "ops").mkdir(exist_ok=True)
        (repo / "ops" / "defs.py").write_text(f"""
from ._types import Amber, Blue
from collections.abc import Iterator
import socket
gate = {control.getsockname()!r}

def routed() -> Iterator[Amber | Blue]:
    if {kind == 'all_empty'}:
        return
    yield Amber(x=11)
    if {kind != 'empty'}:
        yield Blue(word="azure",y=31)
    with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as link:
        try:
            link.bind(gate)
        except OSError:
            link.settimeout(12)
            link.sendto(b"holding",gate)
            if link.recv(8) != b"go":
                raise ValueError("unexpected control message")
    yield Amber(x=12)
    yield Amber(x=11)

def first(xs):
    n = next(xs,None)
    if n is not None:
        with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as link:
            link.sendto(str(n).encode(),gate)
    return n or 0

def total(xs: Iterator[int]) -> int:
    return first(xs) + sum(xs)

def joint(xs: Iterator[int], ys: Iterator[int]) -> int:
    a, b = first(xs), first(ys)
    return 100 * (a + sum(xs)) + b + sum(ys)

def reverse(xs: Iterator[int], ys: Iterator[int]) -> int:
    b = first(ys)+sum(ys)
    return 100*sum(xs)+b

def double(x: int) -> int:
    first(iter([x]))
    return 2*x
""")
        pipeline(repo, f"""
from "ops/defs.py" import routed, total, reverse, double, joint
type Amber {{ x:int }}
type Blue {{ word:str, y:int }}
let (ys:Blue,xs:Amber) = routed()
{angles}
""")
        run = ("run", "flow.tlane", *targets)
        rid = invoke(repo, *run, "--detach")["run_id"]
        signals = {}
        wanted = {b"holding", b"31", b"11"}
        if kind == "all_empty":
            wanted.clear()
        if kind == "empty":
            wanted.remove(b"31")
        if kind in ("reverse", "unused"):
            wanted.remove(b"11")
        try:
            for _ in wanted:
                tag, peer = control.recvfrom(32)
                signals[tag] = peer
            assert set(signals) == wanted
            if wanted:
                status = invoke(repo, "status", rid, "--workers")
                assert status["leases"] == sum(status["workers"].values()) == 1+len(targets)+2*(kind in ("sql","joint"))
                assert invoke(repo, "branch") == []
        except TimeoutError:
            pytest.fail(str((signals, invoke(repo, "status", rid, "--workers"))))
        finally:
            if b"holding" in signals:
                control.sendto(b"go", signals[b"holding"])
        assert invoke(repo, "wait", rid)["status"] == "succeeded"
    closed = ("--store", str(repo.parent / "closed"))
    assert invoke(repo, *closed, "run", "flow.tlane", "xs", "ys")["leases"] == 1
    assert invoke(repo, *closed, *run)["leases"] == len(targets)+2*(kind in ("sql","joint"))
    source = {"xs": ([], "x"), "ys": ([], "y")}
    if kind != "all_empty":
        source["xs"] = ([11, 12, 11], "x")
    if kind not in ("all_empty", "empty"):
        source["ys"] = ([31], "y")
    legs = {}
    for table,(values, column) in source.items():
        fields = column if table == "xs" else "word,y"
        rows = inspect(repo, table, fields)
        assert [r[column] for r in rows] == values
        assert rows == inspect(repo, table, fields, *closed)
        legs[table] = [r["_id"] for r in rows]
    assert set(legs["xs"]).isdisjoint(legs["ys"])
    for table in targets:
        rows = inspect(repo, table, "value")
        if kind in ("reverse","joint"):
            expected = [3431]
        else:
            leg = table[-1] + "s"
            values = source[leg][0]
            expected = [2*x for x in values] if kind == "rows" else [sum(values)]
            if kind == "rows":
                assert [r["_id"] for r in rows] == legs[leg]
        assert [r["value"] for r in rows] == expected
        assert rows == inspect(repo, table, "value", *closed)
    hit = invoke(repo, *run)
    assert hit["leases"] == hit["completed_rows"] == 0

@pytest.mark.parametrize("kind", ["expand","map","independent","alternatives","keyed","route_one","temp","aligned_plane"])
def test_open_row_ports(repo, kind):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(4)
        angles = "let (xs,ys) = pairs(raw.value)"
        sinks = "let answer_x = total(xs.value group all)\nlet answer_y = total(ys.value group all)"
        targets = ["answer_x","answer_y"]
        if kind in ("alternatives","keyed","route_one"):
            symbol = "one" if kind == "route_one" else "alternatives"
            key = ', @key="step"' if kind == "keyed" else ""
            angles = f"let (ys:Blue,xs:Amber) = {symbol}(raw.value{key})"
            sinks = "let answer_x = total(xs.x group all)\nlet answer_y = total(ys.y group all)"
        if kind == "independent":
            angles = "let (xs,ys) = uneven(raw.value)"
        if kind in ("map", "temp", "aligned_plane"):
            angles = "let (xs,ys) = pair(raw.value)"
        if kind == "aligned_plane":
            sinks = "let answer_x = plus(xs.value,ys.value)"
            targets = ["answer_x"]
        temp = "temp " if kind == "temp" else ""
        (repo / "ops").mkdir(exist_ok=True)
        (repo / "ops" / "defs.py").write_text(f"""
from ._types import Amber, Blue
from collections.abc import Iterator
import socket
gate = {control.getsockname()!r}

def source() -> Iterator[int]:
    yield 11
    with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as link:
        try:
            link.bind(gate)
        except OSError:
            link.settimeout(12)
            link.sendto(b"holding",gate)
            if link.recv(8) != b"go":
                raise ValueError("unexpected control message")
    yield 0
    yield 12

def alternatives(x: int) -> Iterator[Amber | Blue]:
    if x:
        yield Amber(x=x,step=2)
        yield Blue(y=x+90,step=2)
        yield Amber(x=x+1,step=1)

def one(x: int) -> Amber | Blue:
    return Amber(x=x,step=2) if x else Blue(y=x+90,step=2)

def pairs(x: int) -> Iterator[tuple[int,int]]:
    if x:
        yield x,x+90
        yield x+1,x+91

def uneven(x: int) -> tuple[list[int],list[int]]:
    return ([x,x+1], [x+90]) if x else ([],[90])

def pair(x: int) -> tuple[int,int]:
    return x,x+90

def signal(n):
    with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as link:
        link.sendto(str(n).encode(),gate)

def total(xs: Iterator[int]) -> int:
    n = next(xs)
    signal(n)
    return n + sum(xs)

def plus(x: int, y:int) -> int:
    signal(x+y)
    return x+y
""")
        pipeline(repo, f"""
from "ops/defs.py" import source, total, plus, one, alternatives, pairs, uneven, pair
type Amber {{ x:int, step:int }}
type Blue {{ y:int, step:int }}
{temp}let raw = source()
{temp}{angles}
{sinks}
""")
        run = ("run", "flow.tlane", *targets)
        rid = invoke(repo, *run, "--detach")["run_id"]
        signals = {}
        wanted = {b"holding", b"101", b"11"}
        if kind == "route_one":
            wanted.remove(b"101")
        if kind == "aligned_plane":
            wanted = {b"holding", b"112"}
        try:
            for _ in wanted:
                tag, peer = control.recvfrom(32)
                signals[tag] = peer
            assert set(signals) == wanted
            status = invoke(repo, "status", rid, "--workers")
            assert status["leases"] == sum(status["workers"].values()) == 2+len(targets)
            assert invoke(repo, "branch") == []
        except TimeoutError:
            pytest.fail(str((signals, invoke(repo, "status", rid, "--workers"))))
        finally:
            if b"holding" in signals:
                control.sendto(b"go", signals[b"holding"])
        assert invoke(repo, "wait", rid)["status"] == "succeeded"
    if kind == "expand":
        x,y = [11,12,12,13],[101,102,102,103]
    elif kind == "independent":
        x,y = [11,12,12,13],[101,90,102]
    elif kind in ("alternatives","keyed"):
        x,y = [11,12,12,13],[101,102]
    elif kind == "route_one":
        x,y = [11,12],[90]
    else:
        x,y = [11,0,12],[101,90,102]
    for name,expected in zip(targets, (x,y)):
        actual = inspect(repo, name, "value")
        assert [r["value"] for r in actual] == ([112,90,114] if kind=="aligned_plane" else [sum(expected)])
    if not temp:
        closed = ("--store", str(repo.parent / "closed"))
        assert invoke(repo, *closed, "run", "flow.tlane:raw")["leases"] == 1
        assert invoke(repo, *closed, *run)["leases"] == 1+len(targets)
        legs = []
        for name,values in (("xs",x),("ys",y)):
            field = name[0] if kind in ("alternatives","keyed","route_one") else "value"
            rows = inspect(repo, name, field)
            assert [r[field] for r in rows] == values
            assert rows == inspect(repo, name, field, *closed)
            legs.append([r["_id"] for r in rows])
        if kind in ("independent","alternatives","keyed","route_one"):
            assert set(legs[0]).isdisjoint(legs[1])
        else:
            assert legs[0] == legs[1]
    hit = invoke(repo, *run)
    assert hit["leases"] == hit["completed_rows"] == 0


@pytest.mark.parametrize("kind", ["single", "independent", "lists", "both_empty", "nested"])
def test_materialized_temporary_ports(repo, kind):
    annotation, initial, expected = {
        "single": ("tuple[int,int]", "(7,9)", [7, 9]),
        "lists": ("list[tuple[int,int]]", "[(7,9),(3,5)]", [10, 14]),
        "both_empty": ("list[tuple[int,int]]", "[]", [0, 0]),
        "independent": ("tuple[list[int],list[int]]", "([], [7,8,7])", [0, 22]),
        "nested": ("tuple[list[int],int]", "([7,3],9)", [10, 9]),
    }[kind]
    left = "nested" if kind == "nested" else "total"
    pipeline(repo, f"""
from "leaf.py" import source, total, nested
temp let (xs,ys) = source()
let x = {left}(xs.value group all)
let y = total(ys.value group all)
""", f"""
from collections.abc import Iterator
def source() -> {annotation}:
    return {initial}
def total(xs: Iterator[int]) -> int:
    return sum(xs)
def nested(xs: Iterator[list[int]]) -> int:
    return sum(map(sum, xs))
""")
    run = ("run", "flow.tlane", "x", "y")
    done = invoke(repo, *run)
    assert done["leases"] == 3 and done["status"] == "succeeded"
    for target, value in zip(("x", "y"), expected, strict=True):
        assert invoke(repo, "sql", f'select value from "flow.tlane:{target}"')==[{"value": value}]
    hit = invoke(repo, *run)
    assert hit["leases"] == hit["completed_rows"] == 0
