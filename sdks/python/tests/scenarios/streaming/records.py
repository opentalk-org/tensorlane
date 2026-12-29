"""Generated nested values across worker, storage, and SQL boundaries."""

import zlib

import tensorlane as tl

from sdk_project import pipeline, repo, finish
from sdk_retry import invoke


def test_generated_list_records_roundtrip(repo):
    from sdk_project import kill_isolated_host

    pipeline(repo, """
type Entry { z: tensor[u8,2], note: str? }
type Packet { entries: list[Entry?]? }
from "leaf.py" import create, invert
let raw = [0,1,2,2]
let packets = create(raw.value)
let changed = invert(packets)
""", """
from ops._types import Entry, Packet

def create(x: int) -> Packet:
    if x < 2:
        return Packet(None if x == 0 else [])
    return Packet([Entry([x, 255], "ok"), None, Entry([0, x], None)])

def invert(row: Packet) -> Packet:
    if row.entries is None:
        return row
    assert all(v is None or isinstance(v, Entry) for v in row.entries)
    return Packet([None if v is None else Entry(v.z[::-1], v.note) for v in row.entries])
""")
    db = tl.connect(repo)
    finish(db.run("flow.tlane:changed"))
    ids = None
    for table, a, b in [("packets", [2, 255], [0, 2]), ("changed", [255, 2], [2, 0])]:
        query = f'SELECT _id, entries FROM "flow.tlane:{table}" ORDER BY _pos'
        rows = db.sql(query).all()
        values = [dict(z=a, note="ok"), None, dict(z=b, note=None)]
        assert [r["entries"] for r in rows] == [None, [], values, values]
        actual = [r["_id"] for r in rows]
        assert len(set(actual)) == 4 and (ids is None or ids == actual)
        ids = actual
    kill_isolated_host(repo)
    assert finish(db.run("flow.tlane:changed"))["leases"] == 0
    assert db.sql(query).all() == rows


def test_large_byte_values_are_stored_out_of_block_and_read_back(repo):
    """storage.md "Files and reads": byte values above 64 KiB leave the 2048-row block
    (here 40 x 4 MiB, above the 128 MiB block budget) and reach consumers as bytes."""
    (repo / "ops").mkdir()
    (repo / "ops" / "clip.py").write_text("""
import zlib

from ._types import Clip


def clips(n: int) -> list[bytes]:
    return [bytes([i % 251]) * (4 << 20) + i.to_bytes(4, "little") for i in range(n)]


def digest(data: bytes) -> int:
    assert isinstance(data, bytes)
    return zlib.crc32(data) ^ len(data)


def split(data: bytes) -> Clip:
    return Clip(pos=data[-4], parts=[data[:1 << 20], data[1 << 20:]])


def sizes(parts: list[bytes]) -> int:
    return sum(len(p) for p in parts)
""")
    pipeline(repo, """
type Clip { pos: int, parts: list[bytes] }
from "ops/clip.py" import clips, digest, split, sizes
store let input = clips(40)
let out = digest(input.value)
let parts = split(input.value)
let total = sizes(parts.parts)
""")
    invoke(repo, "run", "flow.tlane")
    expected = {zlib.crc32(bytes([i % 251]) * (4 << 20) + i.to_bytes(4, "little")) ^ ((4 << 20) + 4)
                for i in range(40)}
    got = invoke(repo, "sql", 'SELECT value FROM "flow.tlane:out"')
    assert {r["value"] for r in got} == expected
    totals = invoke(repo, "sql", 'SELECT value FROM "flow.tlane:total"')
    assert [r["value"] for r in totals] == [(4 << 20) + 4] * 40
    # SQL reads the stored values as content, never as descriptors.
    # A descriptor is 52 bytes; the content is 4 MiB + 4.
    sums = invoke(repo, "sql", 'SELECT MIN(length(value)) AS lo, MAX(length(value)) AS hi, '
                               'COUNT(DISTINCT value) AS d FROM "flow.tlane:input"')
    assert sums == [{"lo": (4 << 20) + 4, "hi": (4 << 20) + 4, "d": 40}]
