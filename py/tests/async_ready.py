"""End-to-end producer completion order vs canonical identities on the real CLI."""
import socket
from time import monotonic
from concurrent.futures import ThreadPoolExecutor

import pytest

from sdk_project import kill_isolated_host, pipeline, repo
from sdk_retry import invoke


@pytest.mark.parametrize("mode", ["replay", "parallel", "temporary"])
def test_ready_async_map_replays_exact_publication(repo, mode):
    simultaneous = mode != "replay"
    with (socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control,
          socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as windows):
        windows.bind(("127.0.0.1", 0))
        windows.settimeout(4)
        control.bind(("127.0.0.1", 0))
        control.settimeout(4)
        code = f"""
from collections.abc import Iterator
import asyncio
import socket

control = {control.getsockname()!r}

async def step(x: int) -> int:
    loop = asyncio.get_running_loop()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.setblocking(False)
        await loop.sock_sendto(gate, bytes([x]), control)
        release = await asyncio.wait_for(loop.sock_recv(gate, 4), 20)
        assert release == b"go"
        return x + 5

def aligned(values: Iterator[int], original: list[int]) -> int:
    result = 0
    for value, source in zip(values, original, strict=True):
        assert value == source + 5, f"mispaired {{value}} with {{source}}"
        result = result * 10 + value
    return result

def by_key(values: list[int], other: list[int]) -> int:
    result = 0
    for value in values + other:
        result = result * 10 + value
    return result

def split(a: Iterator[int]) -> int:
    result = ordinary(a)
    with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as gate:
        gate.sendto(bytes([result]), {windows.getsockname()!r})
    return result

def ordinary(a: Iterator[int]) -> int:
    result = 0
    for value in a:
        result = result * 10 + value
    return result

def combine(a: Iterator[int], b: Iterator[int]) -> int:
    running = 0
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.settimeout(10)
        for x,y in zip(a,b,strict=True):
            assert x == y
            gate.sendto(bytes([x]), control)
            running = running * 10 + x
        gate.sendto(b"complete", control)
        assert gate.recv(4) == b"go"
    return running
"""
        language = """
from "leaf.py" import step, combine, ordinary, aligned, by_key, split
type SourceRow { k:int, value:int }
let data: SourceRow = [{k:1,value:1},{k:2,value:2},{k:1,value:3},{k:2,value:4}]
let mapped = step(data.value)
tune mapped { concurrency = 4 }
let regular = ordinary(mapped.value group all)
let windows = split(mapped.value, @batch=2, @order="ready")
let tail = ordinary(mapped.value, @batch=3, @order="ready")
let ranks = ordinary(mapped.value, @ranks=2, @order="ready")
let spare = ordinary(mapped.value, @ranks=5, @order="ready")
let grouped = ordinary(mapped.value group by data.k, @order="ready")
let keyed = ordinary(mapped.value group by data.k, @batch=2, @order="ready")
let paired = aligned(mapped.value, data.value group all, @order="ready")
let synced = aligned(mapped.value, data.value group by data.k, @order="ready")
let separate: SourceRow = [{k:2,value:2},{k:1,value:1},{k:2,value:4},{k:3,value:3}]
let joined = by_key(mapped.value, separate.value cogroup by data.k == separate.k, @order="ready")
let result = combine(mapped.value, mapped.value group all, @order="ready")
"""
        args = ("run", "flow.tlane", "result", "regular", "windows", "paired") if simultaneous else ("run", "flow.tlane:result")
        if mode == "temporary":
            language += """
from "leaf.py" import ranks_with_side, copy_value, extra
temp let side = extra()
temp let mirror = copy_value(data.value)
let crossed = aligned(mapped.value, mirror.value group all, @order="ready")
let ranked = ranks_with_side(mapped.value, broadcast(side.value), @ranks=2, @order="ready")
"""
            code += """
def ranks_with_side(values: Iterator[int], side: list[int]) -> int:
    assert side == [17, 18]
    return ordinary(values)

def extra() -> Iterator[int]:
    yield 17
    yield 18

def copy_value(x: int) -> int:
    return x
"""
            args += ("crossed", "ranked")
        pipeline(repo, language, code)
        uid = invoke(repo, *args, "--detach")["run_id"]
        remaining = dict(control.recvfrom(32) for _ in range(4))
        assert set(remaining) == {bytes([i]) for i in range(1,5)}
        sent = []
        order = [4,2,1,3]
        try:
            for i in order:
                control.sendto(b"go", remaining.pop(bytes([i])))
                sent.append(i)
                assert control.recv(32) == bytes([i+5])
                if simultaneous and i == 1:
                    # Window 0 is complete while row 3 is still blocked.
                    assert windows.recv(32) == bytes([76])
        except TimeoutError:
            status = invoke(repo, "status", uid)
            pytest.fail(f"consumer withheld completed row {sent} with {len(remaining)} still held, {status}")
        finally:
            for peer in remaining.values():
                control.sendto(b"go", peer)
        tag, peer = control.recvfrom(32)
        assert tag == b"complete"
        if simultaneous:
            control.sendto(b"go", peer)
            info = invoke(repo, "wait", uid)
            expected = (10, 22) if mode == "temporary" else (6, 13)
            assert info["status"] == "succeeded"
            assert (info["leases"], info["completed_rows"]) == expected
            if mode == "temporary":
                ranked = invoke(repo, "sql", 'select value from "flow.tlane:ranked" order by _pos')
                assert ranked == [{"value": 68}, {"value": 97}]
                assert invoke(repo, "sql", 'select value from "flow.tlane:crossed"') == [{"value": 9768}]
            assert invoke(repo, "sql", 'select value from "flow.tlane:regular"') == [{"value":6789}]
            assert invoke(repo, "sql", 'select value from "flow.tlane:result"') == [{"value":9768}]
            assert invoke(repo, "sql", 'select value from "flow.tlane:paired"') == [{"value":9768}]
            actual = invoke(repo,"sql",'select value from "flow.tlane:windows" order by _pos')
            assert actual == [{"value":76},{"value":98}]
            assert windows.recv(32) == bytes([98])
            assert invoke(repo, *args)["leases"] == 0
            if mode == "temporary":
                refresh = "REFRESH flow.tlane:ranked; REFRESH flow.tlane:crossed"
                info = invoke(repo, *args, "--cache", refresh)
                assert (info["leases"], info["completed_rows"]) == (4, 9)
                assert invoke(repo, "sql", 'select value from "flow.tlane:ranked" order by _pos') == ranked
                assert invoke(repo, "sql", 'select value from "flow.tlane:crossed"') == [{"value": 9768}]
                assert invoke(repo, *args)["leases"] == 0
            return
        deadline = monotonic() + 6
        while (status := invoke(repo, "status", uid))["completed_rows"] != 8:
            assert monotonic() < deadline, status
        kill_isolated_host(repo)
        assert invoke(repo, "status", uid)["status"] == "failed"
        assert invoke(repo, "branch") == []
        (repo / "leaf.py").write_text("raise Exception('dirty project read')")
        with ThreadPoolExecutor(max_workers=1) as pool:
            retry = pool.submit(invoke, repo, "retry", uid, "--workers", "1")
            received = [control.recv(32) for _ in range(4)]
            tag, peer = control.recvfrom(32)
            assert tag == b"complete"
            control.sendto(b"go", peer)
            info = retry.result()
            assert received == [bytes([i+5]) for i in order]
        assert info["retry_of"] == uid and info["status"] == "succeeded", info
        assert (info["leases"], info["completed_rows"]) == (1,1)
        query = 'select value from "flow.tlane:result"'
        assert invoke(repo, "sql", query) == [{"value":9768}]
        data = invoke(repo, "sql", 'select _id,_pos,value from "flow.tlane:data" order by _pos')
        values = invoke(repo, "sql", 'select _id,_pos,value from "flow.tlane:mapped" order by _pos')
        assert values == [{**row, "value":row["value"]+5} for row in data]
        (repo / "leaf.py").write_text(code)
        assert invoke(repo, *args)["leases"] == 0
        # An input-order sibling introduced after the ready run must see
        # canonical values. The physical publication sequence is private.
        other = ("run", "flow.tlane:regular")
        standard = 'select value from "flow.tlane:regular"'
        assert invoke(repo, *other)["leases"] == 1
        assert invoke(repo, "sql", standard) == [{"value":6789}]
        # A ready-order replay keeps canonical group, rank and window
        # memberships. Both rank zero and the first key own 6 and 8.
        outputs = {
            "windows": [76, 98], "tail": [768, 9], "ranks": [68, 97], "spare": [6, 7, 8, 9, 0],
            "grouped": [68, 97], "keyed": [68, 97], "synced": [68, 97],
        }
        grouped = ("run", "flow.tlane", *outputs)
        assert invoke(repo, *grouped)["leases"] == len(outputs)
        actual = {}
        for name in outputs:
            records = invoke(repo, "sql", f'select * from "flow.tlane:{name}" order by _pos')
            actual[name] = [row["value"] for row in records]
            if name in {"grouped", "keyed"}:
                assert [row["k"] for row in records] == [1, 2]
        assert actual == outputs
        assert invoke(repo, *grouped)["leases"] == 0
        # A separate cogroup input keeps its own canonical clock, including
        # a key that has no rows in the async domain.
        assert invoke(repo, "run", "flow.tlane:joined")["leases"] == 2
        records = invoke(repo, "sql", 'select k, value from "flow.tlane:joined" order by _pos')
        assert records == [{"k": 1, "value": 681}, {"k": 2, "value": 9724}, {"k": 3, "value": 3}]
        assert invoke(repo, "run", "flow.tlane:joined")["leases"] == 0
        # Same parent values, new identity permutation. Both consumers are
        # eligible, but the input-order sibling must remain a full hit.
        with ThreadPoolExecutor(max_workers=1) as pool:
            refresh = pool.submit(invoke, repo, "run", "flow.tlane", "result", "regular",
                                  "--cache", "REFRESH flow.tlane:mapped")
            peers = dict(control.recvfrom(32) for _ in range(4))
            assert set(peers) == {bytes([i]) for i in range(1,5)}
            for i in range(1,5):
                control.sendto(b"go",peers[bytes([i])])
            try:
                assert [control.recv(32) for _ in range(4)] == [bytes([i+5]) for i in range(1,5)]
                tag, peer = control.recvfrom(32)
                assert tag == b"complete"
                control.sendto(b"go",peer)
            except TimeoutError:
                pytest.fail(f"missing ready-order invalidation: {refresh.result()}")
            info = refresh.result()
        assert (info["leases"], info["completed_rows"]) == (2,5),info
        assert invoke(repo, "sql", query) == [{"value":6789}]
        assert invoke(repo, "sql", standard) == [{"value":6789}]
        assert invoke(repo, "run", "flow.tlane", "result", "regular")["leases"] == 0

@pytest.mark.parametrize("reverse", [False, True])
def test_ready_temporary_parent_and_its_map_share_one_clock(repo, reverse):
    fields = ["mapped.value", "mirror.value"]
    if reverse:
        fields.reverse()
    pipeline(repo, f"""
from "leaf.py" import copy, step, paired
let data = [1,2,3,4]
temp let mirror = copy(data.value)
let mapped = step(mirror.value)
tune mapped {{ concurrency = 4 }}
let crossed = paired({",".join(fields)} group all,@order="ready")
""", f"""
from collections.abc import Iterator

def copy(x: int) -> int:
    return x

async def step(x: int) -> int:
    return 17*x

def paired(a: Iterator[int], b: list[int]) -> int:
    total=0
    for x,y in zip(a,b,strict=True):
        if {reverse}:
            x,y=y,x
        assert x==17*y
        total=10*total+y
    return total
""")
    target = "flow.tlane:crossed"
    first = invoke(repo, "run", target)
    assert (first["leases"], first["completed_rows"]) == (4, 13)
    query = 'select _id, value from "flow.tlane:crossed"'
    rows = invoke(repo, "sql", query)
    assert len(rows) == 1 and rows[0]["value"] == 1234
    kill_isolated_host(repo)
    assert invoke(repo, "run", target)["leases"] == 0
    info = invoke(repo, "run", target, "--cache", "REFRESH " + target)
    assert (info["leases"], info["completed_rows"]) == (2, 5)
    assert invoke(repo, "sql", query) == rows

@pytest.mark.parametrize("expand", [False, True])
def test_ready_whole_refresh_preserves_temporary_parent_history(repo, expand):
    def source(n):
        operation = "many" if expand else "single"
        pipeline(repo, f"""
from "leaf.py" import mirror, {operation}, ordered
let data = [1,2,3,4]
temp let temporary = mirror(data.value)
let mapped = {operation}(temporary.value)
let result = ordered(mapped.value group all,@order="ready")
""", f"""
from collections.abc import Iterator

def mirror(x:int)->int:
    return x

def many(x:int)->Iterator[int]:
    yield x+{n}
    yield x+{n}+20

def single(x:int)->int:
    return x+{n}

def ordered(xs:Iterator[int])->int:
    return sum(xs)
""")

    source(2)
    args = ("run", "flow.tlane:result")
    assert invoke(repo, *args)["leases"] == 4
    query = 'select _id, _pos, value from "flow.tlane:mapped" order by _pos'
    total = 'select value from "flow.tlane:result"'
    before = invoke(repo, "sql", query)
    values = [i+2+offset for i in [1,2,3,4] for offset in ([0,20] if expand else [0])]
    assert [r["value"] for r in before] == values
    assert invoke(repo, "sql", total) == [{"value": sum(values)}]
    source(5)
    rule = "KEEP flow.tlane:mapped; REFRESH flow.tlane:mapped"
    result = invoke(repo, *args, "--cache", rule)
    assert (result["leases"], result["completed_rows"]) == (3, len(values)+5)
    assert invoke(repo, "sql", query) == [dict(row, value=row["value"]+3) for row in before]
    assert invoke(repo, "sql", total) == [{"value": sum(values)+3*len(values)}]
    kill_isolated_host(repo)
    assert invoke(repo, *args)["leases"] == 0
    invoke(repo, *args, "--cache", "UNREFRESH flow.tlane:mapped")
    assert invoke(repo, "sql", query) == before
    assert invoke(repo, "sql", total) == [{"value": sum(values)}]
    assert invoke(repo, *args)["leases"] == 0


@pytest.mark.parametrize("width", [1, 2])
def test_ready_map_bounds_leading_gap_and_replays_vectors(repo, width):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(8)
        vector = width > 1
        ty = "list[int]" if vector else "int"
        pipeline(repo, f"""
from "leaf.py" import apply, collect, repeated
let xs = {list(range(130))}
let out = apply(xs.value{", @batch<=2" if vector else ""})
tune out {{ concurrency=64 }}
let seen = collect(out.value group all,@order="ready")
let replay = repeated(out.value group all,@order="ready")
""", f"""
from collections.abc import Iterator
import socket

control = {control.getsockname()!r}

def apply(value: {ty}) -> {ty}:
    if {"value[0]" if vector else "value"} == 0:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
            gate.settimeout(10)
            gate.sendto(b"blocked", control)
            gate.recv(1)
    return value

def collect(values: Iterator[int]) -> list[int]:
    result = []
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        for i in values:
            gate.sendto(bytes([i]), control)
            result.append(i)
    return result

def repeated(values: Iterator[int]) -> Iterator[int]:
    yield next(values)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.bind(control)
    yield from values
""")
        invoke(repo, "run", "flow.tlane:xs")
        job = invoke(repo, "run", "flow.tlane:seen", "--detach")
        packets = dict(control.recvfrom(8) for _ in range(65 - width))
        control.sendto(b"!", packets.pop(b"blocked"))
        assert set(packets) == {bytes([i]) for i in range(width, 64)}
        assert invoke(repo, "wait", job["run_id"])["status"] == "succeeded"
        assert invoke(repo, "run", "flow.tlane:replay", status=1)["status"] == "failed"
        kill_isolated_host(repo)
        control.close()
        assert invoke(repo, "retry", "--only-errors")["status"] == "succeeded"

        def ordered(name):
            rows = invoke(repo, "sql", f'select value from "flow.tlane:{name}" order by _pos')
            return [row["value"] for row in rows]

        seen = ordered("seen")
        assert seen[:64] == [packet[0] for packet in packets] + list(range(width))
        assert sorted(seen) == ordered("out") == list(range(130))
        assert seen == ordered("replay")
