"""Submit the hosted browser's WAV fixture through the installed Python client."""
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

import tensorlane as tl

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sdks/python/tests"))
import cli  # noqa: E402

Path("tones.py").write_text("""
import io
import wave
import time
import os
from pathlib import Path


def recording() -> Path:
    path = Path(os.environ["TMPDIR"]) / "stereo.wav"
    with wave.open(str(path), "wb") as stream:
        stream.setnchannels(2)
        stream.setsampwidth(2)
        stream.setframerate(16000)
        stream.writeframes(bytes(1280000))
    return path


def wavefile() -> bytes:
    buf = io.BytesIO()
    with wave.open(buf, 'wb') as stream:
        stream.setnchannels(1)
        stream.setsampwidth(2)
        stream.setframerate(16000)
        stream.writeframes(bytes(32000))
    return buf.getvalue()

def delay() -> int:
    time.sleep(120)
    return 17
""")
Path("media.tlane").write_text(
    'from "tones.py" import wavefile, delay, recording\nlet sounds = wavefile()\nlet slow = delay()\nlet stereo = recording()\n'
)
subprocess.run([os.environ["TL_BIN"], "check", "--update-lock", "--codegen"], check=True)
client = cli.open("media.tlane:sounds", store="default:demo", branch="exp/media")
report = json.loads(subprocess.check_output([os.environ["TL_BIN"], "--store", "default:demo", "--json", "doctor"]))
worker, = report["resources"]["nodes"].values()
assert worker["usage"]["build_cache"]["complete"]
assert report["resources"]["recovery"]["stalled_runs"] == 0
plan = client.plan()
first = client.run(plan=plan["plan_hash"], detach=True)
completed = client.wait(first["run_id"], timeout="20s")
assert completed["status"] == "succeeded"
assert client.status()["commit"] == completed["commit"]
assert list(client.iter_sql('SELECT _pos FROM "media.tlane:sounds"')) == [{"_pos": 0}]
assert client.sql('SELECT _pos FROM "media.tlane:sounds"') == [{"_pos": 0}]
try:
    client.run(plan=plan["plan_hash"])
except cli.PlanStale:
    assert client.status()["commit"] == completed["commit"]
else:
    raise AssertionError("obsolete hosted plan was admitted")
run = client.run("media.tlane:slow", detach=True)["run_id"]
observations = client.status(run, workers=True, watch=True)
active = next(observations)
assert active["status"] in ("queued", "running")
assert len(active["live"]["nodes"]) == 1
node, = active["live"]["nodes"].values()
assert node["cpu_millis"] >= 1000 and 0 <= node["available"] <= node["slots"]
usage = node["usage"]
assert min(usage["channel_read_bytes"], usage["channel_written_bytes"]) > 0
assert usage["resident_bytes"] > 0 and usage["peer_cache_bytes"] <= 128 << 20
try:
    client.wait(run, timeout="5ms")
except cli.WaitTimeout:
    assert client.cancel(run)["cancelled"]
else:
    raise AssertionError("expected bounded wait")
assert list(observations)[-1]["status"] == "cancelled"
try:
    client.wait(run)
except cli.RunCancelled as error:
    assert error.result["run_id"] == run
else:
    raise AssertionError("expected durable cancellation")
files = cli.open("media.tlane:stereo", store="default:demo", branch="exp/stereo")
assert files.run()["status"] == "succeeded"
print("Hosted SDK plan, run, status, wait, cancel, streamed SQL and typed failures passed")

# Input bodies and rewritten columns travel on distinct, signed PUTs.
Path("edited.tlane").write_text("""
external records: { key id: int, x: int }
let computed = sql`SELECT x * 2 AS y FROM ${records}`
""")
subprocess.run([os.environ["TL_BIN"], "check", "--update-lock", "--codegen"], check=True)
branch = "exp/edit"
address = "edited.tlane:records"
records = cli.open(address, store="default:demo", branch=branch)
try:
    cli.open(address, store="restricted:demo", branch=branch).append({"id": 5, "x": 1})
except tl.PermissionDenied:
    pass
else:
    raise AssertionError("a client credential published an edit")
assert records.append([dict(id=i, x=i) for i in [3, 5, 6]])["rows"] == 3
query = 'SELECT _pos, _id, id, x FROM "edited.tlane:records" ORDER BY _pos'
before = records.sql(query)
assert [r["id"] for r in before] == [3, 5, 6]
for change in [dict(id=3, x=9), dict(id=11, x="bad")]:
    try:
        records.append(change)
    except cli.TensorlaneError:
        assert records.sql(query) == before
    else:
        raise AssertionError("invalid edit was accepted")
assert records.upsert([dict(id=6, x=17), dict(id=99, x=15)])["rows"] == 2
assert records.delete([dict(id=5), dict(id=19)])["rows"] == 2
after = records.sql(query)
assert after[:2] == [before[0], dict(before[2], x=17)]
assert after[2]["_pos"] == 3 and after[2]["id"] == 99
assert records.delete(dict(id=99))["rows"] == 1
assert records.append(dict(id=99, x=11))["rows"] == 1
assert records.sql(query)[-1]["_pos"] == 4
assert records.run("edited.tlane:computed")["status"] == "succeeded"
assert records.sql('SELECT y FROM "edited.tlane:computed" ORDER BY _pos') == [
    {"y": 6}, {"y": 34}, {"y": 22}
]
# Stage several pages under the same head. A late duplicate must also
# roll back the completed packs from all preceding pages.
def added_rows():
    for i in range(8193):
        yield dict(id=i+100, x=i)


assert records.append(added_rows())["rows"] == 8193
summary = 'SELECT count(*) AS n, sum(x) AS total FROM "edited.tlane:records"'
expected = [{"n":8196, "total":31 + sum(range(8193))}]
assert records.sql(summary) == expected
try:
    records.upsert(dict(id=100 + i % 8192, x=-i) for i in range(8193))
except cli.TensorlaneError as error:
    assert "duplicate edit key" in str(error)
    assert records.sql(summary) == expected
else:
    raise AssertionError("a later page repeated a key")
assert records.upsert(dict(_id=before[2]["_id"], id=6, x=31))["rows"] == 1
assert records.sql(query + " LIMIT 2")[-1] == dict(before[2], x=31)
assert records.delete({"_id": before[0]["_id"]})["rows"] == 1
assert records.append(dict(id=3, x=5))["rows"] == 1
assert records.sql(summary) == [{"n": 8196, "total": 47 + sum(range(8193))}]
print("Hosted SDK guarded append, upsert, deletion, sparse identities and downstream SQL passed")

# Distinguish all three choices in a single replacement block and prove
# that undo alone never invokes the new function.
Path("mask.tlane").write_text("""
from "mask.py" import plus
let rows = [1,2,3,4]
let result = plus(rows.value)
""")
leaf = Path("mask.py")
leaf.write_text("def plus(v: int) -> int:\n    return v+1\n")
subprocess.run([os.environ["TL_BIN"], "check", "--update-lock", "--codegen"], check=True)
name = "mask.tlane:result"
mask = cli.open(name, store="default:demo", branch="exp/mask")
assert mask.run()["completed_rows"] == 8
selection = f'SELECT _pos, _id, value FROM "{name}" ORDER BY _pos'
base = mask.sql(selection)
leaf.write_text("def plus(v: int) -> int:\n    return v+10\n")
assert mask.run(cache=f"KEEP {name}; REFRESH {name} WHERE _pos < 2")["completed_rows"] == 2
assert mask.sql(selection) == [dict(r, value=r["value"] + 9) if r["_pos"] < 2 else r for r in base]
mixed = f"REFRESH {name} WHERE value = 4; UNREFRESH {name} WHERE _pos = 1"
assert mask.run(cache=mixed)["completed_rows"] == 1
assert mask.sql(selection) == [dict(r, value=r["value"] + 9) if r["_pos"] % 2 == 0 else r for r in base]
assert mask.run(cache=f"UNREFRESH {name} WHERE value >= 10")["completed_rows"] == 0
assert mask.sql(selection) == base
print("Hosted SDK ordered masked refresh and undo retained row identities")

# Server-side paths never enter the edit. The SDK snapshots the caller's
# file, then the trusted node promotes the whole affected blob column.
Path("sizes.py").write_text("""
from pathlib import Path
def length(recording: Path) -> int:
    return len(recording.read_bytes())
""")
Path("recordings.tlane").write_text("""
from "sizes.py" import length
external tape: { key id: int, recording: blob }
let sizes = length(tape.recording)
""")
subprocess.run([os.environ["TL_BIN"], "check", "--update-lock", "--codegen"], check=True)
tape = cli.open("recordings.tlane:tape", store="default:demo", branch="exp/files")
assert tape.append([dict(id=1, recording=b"a"), dict(id=2, recording=b"bb")])["rows"] == 2


def check_recordings(expected):
    assert tape.run("recordings.tlane:sizes")["status"] == "succeeded"
    assert tape.sql('SELECT value FROM "recordings.tlane:sizes" ORDER BY _pos') == [
        dict(value=n) for n in expected
    ]


with TemporaryDirectory() as external:
    upload = Path(external) / "sample"
    upload.write_bytes(bytes(65537))
    assert tape.upsert(dict(id=1, recording=upload))["rows"] == 1
check_recordings([65537, 2])
assert tape.upsert(dict(id=2, recording=b"four"))["rows"] == 1
check_recordings([65537, 4])
assert tape.delete(dict(id=1))["rows"] == 1
check_recordings([4])
assert tape.delete(dict(id=2))["rows"] == 1
assert tape.sql('SELECT id FROM "recordings.tlane:tape"') == []
with TemporaryDirectory() as external:
    upload = Path(external) / "sample"
    with upload.open("wb") as stream:
        stream.truncate((64 << 20) + 1)
    assert tape.upsert([dict(id=2, recording=upload), dict(id=4, recording=b"ok")])["rows"] == 2
check_recordings([(64 << 20) + 1, 2])
assert tape.delete([dict(id=2), dict(id=4)])["rows"] == 2
assert tape.sql('SELECT id FROM "recordings.tlane:tape"') == []
print("Hosted SDK private file snapshots and mixed blob replacement passed")

# Mutating one tuple leg selects whole parents, including all sibling
# emissions. Verify the old IDs and ordering return after undo.
Path("pair.tlane").write_text("""
from "pair.py" import f
let input = [2,0,3,2]
let (a,b) = f(input.value)
""")
for expands in (False, True):
    def source(n):
        ty = "list[int]" if expands else "int"
        value = f"[100*x+i for i in range(x-{n})], [x+{n}]" if expands else f"x+{n}, x*{n}"
        Path("pair.py").write_text(f"def f(x: int) -> tuple[{ty},{ty}]:\n    return {value}\n")

    source(0)
    subprocess.run([os.environ["TL_BIN"], "check", "--update-lock", "--codegen"], check=True)
    a, b = "pair.tlane:a", "pair.tlane:b"
    pair = cli.open(a, store="default:demo", branch="exp/expansion" if expands else "exp/tuple")

    def outputs():
        return tuple(pair.sql(f'SELECT _pos, _id, value FROM "{name}" ORDER BY _pos') for name in (a, b))

    pair.run()
    original = outputs()
    source(2)
    assert pair.run(cache=f"KEEP {a}; REFRESH {a} WHERE _pos=0")["status"] == "succeeded"
    changed = outputs()
    assert [r["value"] for r in changed[0]] == ([300,301,302,200,201] if expands else [4,0,3,2])
    assert [r["value"] for r in changed[1]] == ([4,0,3,2] if expands else [4,0,0,0])
    assert pair.run(cache=f"UNREFRESH {b} WHERE value=4")["completed_rows"] == 0
    assert outputs() == original
print("Hosted masked tuple and expansion refresh restored child order and identity")

# Compare replacement coordinates, including a re-entering survivor, with
# the permanent positions assigned at ingestion. The changed group key
# must invalidate both the departed group and the receiving group.
Path("delta.py").write_text("def total(values: list[int]) -> int:\n    return sum(values)\n")
Path("delta.tlane").write_text("""
from "delta.py" import total
external items: { key id:int, grp:int, x:int, tag:int }
let kept = sql`SELECT x * 2 AS y FROM ${items} WHERE x > 0`
let sums = total(items.x group by items.grp)
let squared = sql`SELECT x * x AS y, tag AS tag FROM ${items}`
let mapped = sql`SELECT y+1 AS z FROM ${squared}`
""")
subprocess.run([os.environ["TL_BIN"], "check", "--update-lock", "--codegen"], check=True)
items = cli.open("delta.tlane:items", store="default:demo", branch="exp/deltas")
data = [dict(id=i, grp=k, x=2**i, tag=1) for i,k in enumerate([9, 2, 5, 9, 8])]
items.append(data)


def check_changes(expected_groups, cached, completed):
    assert items.run("delta.tlane:mapped")["completed_rows"] == completed
    items.run("delta.tlane:kept")
    job = items.run("delta.tlane:sums")["run_id"]
    groups = items.sql('SELECT grp,value FROM "delta.tlane:sums" ORDER BY _pos')
    assert [(r["grp"], r["value"]) for r in groups] == expected_groups
    assert items.sql(f"SELECT sum(rows_cached) AS n FROM calls WHERE job='{job}'") == [{"n": cached}]
    inputs = items.sql('SELECT _pos,_id,x FROM "delta.tlane:items" ORDER BY _pos')
    survivors = items.sql('SELECT _pos,_id,y FROM "delta.tlane:kept" ORDER BY _pos')
    assert survivors == [dict(_pos=r["_pos"], _id=r["_id"], y=2*r["x"]) for r in inputs if r["x"] > 0]
    mapped = items.sql('SELECT z FROM "delta.tlane:mapped" ORDER BY _pos')
    assert mapped == [dict(z=r["x"]**2 + 1) for r in inputs]


check_changes([(9, 9), (2, 2), (5, 4), (8, 16)], 0, 10)
items.upsert([dict(data[0], grp=5, x=-1), dict(data[3], tag=6)])
check_changes([(5, 3), (2, 2), (9, 8), (8, 16)], 2, 2)
items.upsert(dict(data[0], grp=5, x=3))
check_changes([(5, 7), (2, 2), (9, 8), (8, 16)], 3, 2)
print("Hosted projected map, filter and group deltas passed")

# The hosted Workbench traces a derived row to its verified Python inputs.
Path("trace.py").write_text("def twice(v: int) -> int:\n    return v * 2\n")
Path("trace.tlane").write_text('from "trace.py" import twice\nlet base = [5, 6]\nlet doubled = twice(base.value)\n')
subprocess.run([os.environ["TL_BIN"], "check", "--update-lock", "--codegen"], check=True)
traced = cli.open("trace.tlane:doubled", store="default:demo", branch="exp/trace")
assert traced.run()["status"] == "succeeded"
assert traced.sql('SELECT value FROM "trace.tlane:doubled" ORDER BY _pos') == [{"value": 10}, {"value": 12}]
print("Hosted trace fixture published")
