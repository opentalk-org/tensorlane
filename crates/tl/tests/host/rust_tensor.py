"""Generated Rust fields can share a Vec representation without sharing a physical type."""


def test_tensors(cli, repo, stop):
    (repo / "pipeline.tlane").write_text("""
type Frame {
  flags: tensor[bool, 2]
  halves: tensor[f16, 2]
  matrix: tensor[f32, 2, 2]
  optional: tensor[f64, 2]?
  signed8: tensor[i8, 2]
  signed16: tensor[i16, 2]
  signed32: tensor[i32, 2]
  signed64: tensor[i64, 2]
  unsigned8: tensor[u8, 2]
  unsigned16: tensor[u16, 2]
  unsigned32: tensor[u32, 2]
  unsigned64: tensor[u64, 2]
  samples: list[int]
  payload: bytes
}
from "vectors.rs" import frame, reverse, broken, projected
let data = [3, 0, 1, 3]
let frames = frame(data.value)
let inverted = reverse(frames)
let wrong = broken(data.value)
let inspected = projected(frames.matrix, frames.optional)
""")
    (repo / "vectors.rs").write_text("""
mod types;
use types::Frame;
pub fn frame(x: i64) -> Frame {
    let a = x as f32;
    Frame {
        flags: vec![x == 0, x != 0],
        halves: vec![rs_worker::f16::from_f32(-1.25), rs_worker::f16::from_f32(a)],
        matrix: vec![a + 0.5, 2., -3., 12.75],
        optional: (x != 0).then(|| vec![x as f64, -2.25]),
        signed8: vec![i8::MIN, i8::MAX],
        signed16: vec![i16::MIN, i16::MAX],
        signed32: vec![i32::MIN, i32::MAX],
        signed64: vec![i64::MIN, i64::MAX],
        unsigned8: vec![0, u8::MAX],
        unsigned16: vec![0, u16::MAX],
        unsigned32: vec![0, u32::MAX],
        unsigned64: vec![0, u64::MAX],
        samples: (0..x).collect(),
        payload: vec![255, x as u8, 0],
    }
}
pub fn reverse(mut f: Frame) -> Frame {
    f.flags.reverse(); f.halves.reverse(); f.matrix.reverse();
    if let Some(v) = &mut f.optional { v.reverse(); }
    f.signed8.reverse(); f.signed16.reverse(); f.signed32.reverse(); f.signed64.reverse();
    f.unsigned8.reverse(); f.unsigned16.reverse(); f.unsigned32.reverse(); f.unsigned64.reverse();
    f.samples.reverse(); f.payload.reverse();
    f
}
pub fn projected(data:rs_worker::Tensor<f32>,maybe:Option<rs_worker::Tensor>)->i64 {
    assert_eq!(data.shape(),[2,2]);
    assert!(maybe.as_ref().is_none_or(|t|t.shape()==[2]));
    if maybe.is_some(){data.values()[0] as i64}else{-1}
}
pub fn broken(x: i64) -> Frame {
    let mut f = frame(x);
    if x == 0 { f.matrix.pop(); }
    if x == 1 { f.matrix.push(4.); }
    f
}
""")
    assert cli("check", "--codegen", "--update-lock")["ok"]
    target = "pipeline.tlane:inverted"
    cold = cli("--locked", "run", target)
    assert (cold["leases"], cold["completed_rows"]) == (4, 12), cold
    expected = []
    for x in (3, 0, 1, 3):
        values = {
            "flags": [x == 0, x != 0], "halves": [-1.25, float(x)],
            "matrix": [x + 0.5, 2., -3., 12.75], "samples": list(range(x)),
            "optional": [float(x), -2.25] if x else None,
            "payload": bytes([255, x, 0]),
        }
        for bits in (8, 16, 32, 64):
            values[f"signed{bits}"] = [-2**(bits-1), 2**(bits-1)-1]
            values[f"unsigned{bits}"] = [0, 2**bits-1]
        expected.append(values)
    ids = None
    for table in ("frames", "inverted"):
        fields = ", ".join(expected[0])
        sql = f'SELECT _pos, _id, {fields} FROM "pipeline.tlane:{table}" ORDER BY _pos'
        rows = cli("sql", sql)
        actual = [r["_id"] for r in rows]
        assert len(set(actual)) == 4 and (ids is None or ids == actual)
        ids = actual
        for i, (row, want) in enumerate(zip(rows, expected, strict=True)):
            assert row["_pos"] == i
            for key, values in want.items():
                if values is not None and table == "inverted":
                    values = values[::-1]
                if key == "payload":
                    values = values.hex()
                assert row[key] == values, (key, row[key], values)
                if isinstance(values, list):
                    assert [type(x) for x in row[key]] == [type(x) for x in values]
    for restart in (False, True):
        if restart:
            stop(repo / ".tensorlane" / "host.sock")
        hit = cli("--locked", "run", target)
        assert hit["leases"] == hit["completed_rows"] == 0
        assert cli("sql", sql) == rows
    wrong = "pipeline.tlane:wrong"
    failed = cli("--locked", "run", wrong, code=1)
    assert failed["status"] == "failed" and "tensor length" in failed["error"], failed
    assert cli("plan", wrong)["destination"] == hit["commit"]
    assert cli("sql", sql) == rows
    inspected = cli("--locked", "run", "pipeline.tlane:inspected")
    assert inspected["status"] == "succeeded"
    projected = cli("sql", 'SELECT value FROM "pipeline.tlane:inspected" ORDER BY _pos')
    assert [r["value"] for r in projected] == [3, -1, 1, 3]
    print("Rust generated tensors, binary and lists passed all widths, restart and malformed shape")


def test_records(cli, repo, stop):
    (repo / "pipeline.tlane").write_text("""
type Entry { z: tensor[u8,2], note: str? }
type Packet { entries: list[Entry?]? }
from "packets.rs" import create, invert, count, explode
let raw = [0,1,2,2]
let packets = create(raw.value)
let changed = invert(packets)
let input: Packet = [{entries: none}, {entries: []},
  {entries: [{z:[2,255], note:"ok"}, none, {z:[0,2]}]}]
let reversed = invert(input)
let direct = invert({entries:[{z:[2,255], note:"ok"}, none, {z:[0,2]}]})
let queried = sql`SELECT packet.payload AS entries FROM ${changed} AS packet(payload)`
let concrete = explode(raw.value)
let sizes = count(concrete)
""")
    (repo / "packets.rs").write_text("""
mod types;
use types::{Entry, Packet};

pub fn create(x:i64)->Packet {
    Packet { entries: match x {
        0 => None, 1 => Some(vec![]),
        _ => Some(vec![Some(Entry{ z: vec![x as u8,255], note: Some("ok".into()) }),
                         None, Some(Entry{ z: vec![0,x as u8], note: None })]),
    }}
}
pub fn invert(mut p:Packet)->Packet {
    for entry in p.entries.iter_mut().flatten().flatten() { entry.z.reverse(); }
    p
}
pub fn explode(x:i64)->Vec<Vec<Entry>> {
    vec![(0..x).map(|i| Entry{ z: vec![i as u8, 255], note: None }).collect()]
}
pub fn count(rows:Vec<Entry>)->i64 { rows.len() as i64 }
""")
    assert cli("check", "--codegen", "--update-lock")["ok"]
    targets = ("pipeline.tlane", "changed", "sizes", "queried", "reversed", "direct")
    assert cli("--locked", "run", *targets)["status"] == "succeeded"
    query = 'SELECT entries FROM "pipeline.tlane:changed" ORDER BY _pos'
    values = [dict(z=[255, 2], note="ok"), None, dict(z=[2, 0], note=None)]
    rows = cli("sql", query)
    assert [r["entries"] for r in rows] == [None, [], values, values]
    assert cli("sql", query.replace(":changed", ":queried")) == rows
    assert cli("sql", query.replace(":changed", ":reversed")) == rows[:3]
    assert cli("sql", query.replace(":changed", ":direct")) == rows[2:3]
    sizes = cli("sql", 'SELECT value FROM "pipeline.tlane:sizes" ORDER BY _pos')
    assert [r["value"] for r in sizes] == [0, 1, 2, 2]
    stop(repo / ".tensorlane" / "host.sock")
    assert cli("--locked", "run", *targets)["leases"] == 0
    assert cli("sql", query) == rows


def test_timestamps(cli, repo, stop):
    (repo / "pipeline.tlane").write_text("""
type Stamps { at: timestamp, stamps: list[timestamp?] }
from "times.rs" import event, times, count, constant, utc
let values = [-1, 0, 1000001]
let ts = event(values.value)
let instants = utc(ts.value)
let rows = times(instants.value)
let restored = count(rows)
let literal = constant("AQD/", "1970-01-01T00:00:00.000005Z", "AQD/")
""")
    (repo / "times.rs").write_text("""
mod types;
use types::Stamps;
use rs_worker::Timestamp;
use rs_worker::chrono::{DateTime,Utc};
pub fn utc(x:DateTime<Utc>)->DateTime<Utc> { x }
pub fn constant(bytes:&[u8], at:Timestamp, payload:rs_worker::Blob)->i64 {
    assert_eq!(bytes,[1,0,255]);
    assert_eq!(payload.read_range(0..payload.len()).unwrap().as_ref(),bytes);
    at.0
}
pub fn event(x: i64) -> Timestamp { Timestamp(x) }
pub fn times(at: Timestamp) -> Stamps { Stamps { at:at.0, stamps:vec![None, Some(at.0)] } }
pub fn count(row: Stamps) -> i64 {
    assert_eq!(row.stamps, vec![None,Some(row.at)]);
    row.at
}
""")
    assert cli("check", "--codegen", "--update-lock")["ok"]
    for restart in [False, True]:
        if restart:
            stop(repo / ".tensorlane" / "host.sock")
        result = cli("--locked", "run", "pipeline.tlane", "restored", "literal")
        assert (result["leases"] == 0) == restart
        rows = cli("sql", 'SELECT value FROM "pipeline.tlane:restored" ORDER BY _pos')
        assert [r["value"] for r in rows] == [-1, 0, 1000001]
        assert cli("sql", 'SELECT value FROM "pipeline.tlane:literal"') == [dict(value=5)]


def test_blobs(cli, repo, stop):
    """The node authorizes one descriptor per visible blob, including nested fields."""
    (repo / "pipeline.tlane").write_text("""
type File { data: blob }
type Parcel { files: list[File?] }
from "files.rs" import save, copy, inspect, total
let sizes = [4, 70000, 4194305]
let payload = save(sizes.value)
let forwarded = copy(payload)
let read = inspect(forwarded)
let total_bytes = total(forwarded group all)
""")
    (repo / "files.rs").write_text("""
mod types;
use types::{File, Parcel};
pub fn save(n:i64)->Parcel {
    let mut data=vec![0; n as usize];
    data[n as usize-1]=37;
    Parcel{files:vec![None,Some(File{data:data.into()})]}
}
pub fn copy(p:Parcel)->Parcel {p}
pub fn total(items:impl Iterator<Item=Parcel>+Send)->i64 {
    std::thread::scope(|s| s.spawn(move||items.map(inspect).sum()).join().unwrap())
}
pub fn inspect(p:Parcel)->i64 {
    assert!(p.files[0].is_none());
    let file=&p.files[1].as_ref().unwrap().data;
    assert_eq!(file.read_range(file.len()-2..file.len()).unwrap().as_ref(),[0,37]);
    file.len() as i64
}
""")
    assert cli("check", "--codegen", "--update-lock")["ok"]
    assert cli("--locked", "run", "pipeline.tlane:forwarded")["status"] == "succeeded"
    stop(repo / ".tensorlane" / "host.sock")
    cmd = ("--locked", "run", "pipeline.tlane", "read", "total_bytes")
    assert cli(*cmd)["status"] == "succeeded"
    rows = cli("sql", 'SELECT value FROM "pipeline.tlane:read" ORDER BY _pos')
    assert [r["value"] for r in rows] == [4, 70000, 4194305]
    assert cli("sql", 'SELECT value FROM "pipeline.tlane:total_bytes"') == [dict(value=4+70000+4194305)]
    assert cli(*cmd)["leases"] == 0
