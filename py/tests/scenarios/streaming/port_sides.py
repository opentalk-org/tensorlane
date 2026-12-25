"""One routed parent can drive a row and supply an independent side port."""
import pytest

from sdk_project import pipeline, repo
from sdk_retry import invoke


@pytest.mark.parametrize("kind", ["latest", "broadcast", "both", "temp", "sample_both", "empty"])
def test_open_port_sides(repo, kind):
    call = {
        "latest": "bias(xs.x,latest(ys.y))",
        "broadcast": "add(xs.x,broadcast(ys.y))",
        "temp": "add(xs.x,broadcast(ys.y))",
        "both": "mix(xs.x,broadcast(ys.y),latest(ys.y))",
        "sample_both": "bias(latest(xs.x),latest(ys.y))",
        "empty": "bias(xs.x,latest(ys.y))",
    }[kind]
    temp = "temp " if kind == "temp" else ""
    (repo / "ops").mkdir(exist_ok=True)
    (repo / "ops" / "defs.py").write_text(f"""
from ._types import Amber, Blue
from collections.abc import Iterator

def source() -> Iterator[Amber | Blue]:
    yield Amber(x=11)
    if {kind != "empty"}:
        yield Blue(tag="a", y=23)
        yield Blue(tag="b", y=24)
    yield Amber(x=12)

def bias(x: int, y: int) -> int:
    return x + 100*y

def add(x: int, ys: list[int]) -> int:
    return x + sum(ys)

def mix(x: int, ys: list[int], y: int) -> int:
    return x + sum(ys) + 100*y
""")
    pipeline(repo, f"""
from "ops/defs.py" import source, bias, add, mix
type Amber {{ x:int }}
type Blue {{ tag:str, y:int }}
{temp}let (ys:Blue, xs:Amber) = source()
let out = {call}
""")
    run = ("run", "flow.tlane:out")
    result = invoke(repo, *run, status=int(kind == "empty"))
    if kind == "empty":
        assert "latest" in result["error"] and invoke(repo, "branch") == []
        return
    assert result["leases"] == 2 and result["status"] == "succeeded", result
    expected = [12] if kind == "sample_both" else [11, 12]
    extra = 47 if kind in ("broadcast", "both", "temp") else 0
    extra += 2400 if kind in ("latest", "both", "sample_both") else 0
    query = 'select _id, value from "flow.tlane:out" order by _pos'
    rows = invoke(repo, "sql", query)
    assert [r["value"] for r in rows] == [x + extra for x in expected]
    if not temp:
        closed = ("--store", str(repo.parent / "closed"))
        assert invoke(repo, *closed, "run", "flow.tlane", "xs", "ys")["leases"] == 1
        assert invoke(repo, *closed, *run)["leases"] == 1
        assert invoke(repo, *closed, "sql", query) == rows
    hit = invoke(repo, *run)
    assert hit["leases"] == hit["completed_rows"] == 0
