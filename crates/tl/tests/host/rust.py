"""Exercise the local standalone Rust builder and two operators via the CLI.

Build tl and rs-worker together. Run this file with the path to the executable
on a Linux host with the installation described in docs/cli.md.
"""
import json
import os
from pathlib import Path
import select
import signal
import socket
import struct
import subprocess
import sys
import tempfile


sys.path.insert(0, str(Path(__file__).resolve().parent))
from rust_loop import test_loop


def stop(path):
    if not path.exists():
        return
    with socket.socket(socket.AF_UNIX) as link:
        link.settimeout(10)
        link.connect(str(path))
        pid, uid, _ = struct.unpack("3i", link.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
        assert uid == os.getuid() and pid > 1
        fd = os.pidfd_open(pid)
        try:
            signal.pidfd_send_signal(fd, signal.SIGTERM)
            assert select.select([fd], [], [], 10)[0], "local host did not exit"
        finally:
            os.close(fd)


def test_live(cli, repo):
    """The third operation must observe 22 before the producer can emit 12.

    With two sources the consumer drains its second input first. Resolving
    its executable must keep both producers available for the same cohort.
    """
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.bind(("127.0.0.1", 0))
        gate.settimeout(10)
        address = f"127.0.0.1:{gate.getsockname()[1]}"
        (repo / "start.rs").write_text("""
pub fn bonus() -> impl Iterator<Item=i64> { [4,5].into_iter() }
pub fn numbers() -> impl Iterator<Item=i64> {
    let gate = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    gate.set_read_timeout(Some(std::time::Duration::from_secs(8))).unwrap();
    [11,12].into_iter().map(move |x| {
        if x == 12 {
            gate.send_to(b"hold", "ADDRESS").unwrap();
            let mut cmd = [0];
            gate.recv(&mut cmd).expect("input not consumed");
            assert_eq!(cmd, [1]);
        }
        x
    })
}
""".replace("ADDRESS", address))
        (repo / "finish.rs").write_text("""
pub fn combine(xs: impl Iterator<Item=i64>, ys: impl Iterator<Item=i64>) -> i64 {
    let extra = ys.sum::<i64>();
    sum(twice(xs)) + extra
}
pub fn twice(xs: impl Iterator<Item=i64>) -> impl Iterator<Item=i64> {
    xs.map(|x| x*2)
}
pub fn sum(xs: impl Iterator<Item=i64>) -> i64 {
    xs.inspect(|x| if *x == 22 {
        std::net::UdpSocket::bind("127.0.0.1:0").unwrap().send_to(b"seen", "ADDRESS").unwrap();
    }).sum()
}
""".replace("ADDRESS", address))
        common = """
from "start.rs" import numbers, bonus
from "finish.rs" import twice, sum, combine
let source = numbers()
"""
        chain = """
let middle = twice(source.value group all)
let answer = sum(middle.value group all)
"""
        siblings = """
let extra = bonus()
let answer = combine(source.value, extra.value cogroup all)
"""
        for refresh, branch in ((False, "main"), (True, "main"), (False, "siblings")):
            fanin = branch == "siblings"
            (repo / "pipeline.tlane").write_text(common + (siblings if fanin else chain))
            assert cli("check", "--codegen", "--update-lock")["ok"]
            run = ("--locked", "run", "pipeline.tlane:answer", "--branch", branch)
            extra = ("--cache", "REFRESH pipeline.tlane:source") if refresh else ()
            started = cli(*run, *extra, "--detach")
            rid = started["run_id"]
            packets = {}
            while b"hold" not in packets:
                value, peer = gate.recvfrom(8)
                packets[value] = peer
            try:
                status = cli("status", rid)
                assert status["leases"] == (2 if refresh else 5), status
                if not refresh and b"seen" not in packets:
                    assert gate.recv(8) == b"seen"
            finally:
                gate.sendto(b"\x01", packets[b"hold"])
            done = cli("wait", rid)
            assert done["status"] == "succeeded", done
            counts = (done["leases"], done["completed_rows"])
            print("live Rust", branch, refresh, counts, flush=True)
            assert counts == ((2, 2) if refresh else (5, 5))
            result = cli("sql", 'SELECT value FROM "pipeline.tlane:answer"', "--branch", branch)
            assert result == [{"value": 55 if fanin else 46}]
            hit = cli(*run)
            assert hit["leases"] == hit["completed_rows"] == 0
            assert hit["git_sha"] != done["git_sha"]


def test_forms(cli, repo):
    """One checked symbol may be a vector map or a grouped expansion."""
    (repo / "adjust.rs").write_text("""
mod types;
use types::Point;
pub fn combine(xs: impl Iterator<Item=i64>, ys: impl Iterator<Item=i64>) -> i64 {
    let second = ys.sum::<i64>();
    second * 100 + xs.sum::<i64>()
}
pub fn positions(rows: Vec<Point>) -> i64 {
    rows.into_iter().map(|p| p.x*10+p.k).sum()
}
pub fn records(rows: impl Iterator<Item=Point>) -> impl Iterator<Item=i64> {
    rows.map(|p| p.x*10+p.k)
}
pub fn empty() -> Vec<i64> { Vec::new() }
pub fn skew(xs: Vec<i64>) -> Vec<i64> {
    if xs[0] == 2 { vec![1,2,3] } else { vec![4] }
}
pub fn late(x: i64) -> Vec<i64> {
    if x == 0 { panic!("failed after parent one") }
    vec![x]
}
pub fn spread(x: i64) -> Vec<i64> { (0..x).map(|i| 10*x+i).collect() }
pub fn total(xs: Vec<i64>) -> i64 { xs.iter().sum() }
pub fn reverse(mut xs: Vec<i64>) -> Vec<i64> { xs.reverse(); xs }
pub fn balance(xs: Vec<i64>, ys: Vec<i64>) -> i64 {
    100 * xs.iter().sum::<i64>() - ys.iter().sum::<i64>()
}
""")
    (repo / "pipeline.tlane").write_text("""
from "adjust.rs" import spread, total, reverse, balance, combine, positions, records, empty, late, skew
type Point { k:int, x:int }
let a: Point = [{k:2,x:3},{k:1,x:0},{k:2,x:7},{k:2,x:9}]
type Other { uid:int, y:int }
let b: Other = [{uid:1,y:4},{uid:3,y:9},{uid:1,y:2}]
let t = [2,0,3,2]
let expanded = spread(t.value)
let overall = total(t.value group all)
let folded = total(a.x group by a.k)
let both = balance(a.x,b.y cogroup by a.k == b.uid)
let pieces = reverse(a.x group by a.k, @batch=2)
let ranks = total(t.value, @ranks=5)
let windows = reverse(t.value, @batch=3)
let vectors = reverse(t.value, @batch<=2)
let arg_order = combine(a.x,a.k group all)
let together = combine(a.x,b.y cogroup by a.k == b.uid)
let listed = positions(a group by a.k)
let streamed = records(a group all)
let keyed = records(a group by a.k)
let z = empty()
let blanks = total(z.value group all)
let skewed = skew(t.value, @batch<=2)
let interrupted = late(t.value)
let whole = balance(a.x,b.y cogroup all)
""")
    values = [2, 0, 3, 2]
    expected = dict(
        expanded=[10 * x + i for x in values for i in range(x)],
        overall=[sum(values)],
        folded=[(2, 19), (1, 0)],
        both=[(2, 1900), (1, -6), (3, -9)],
        pieces=[(2, 7), (2, 3), (2, 9), (1, 0)],
        ranks=[2, 0, 3, 2, 0],
        windows=[3, 0, 2, 2],
        vectors=[0, 2, 2, 3],
        arg_order=[719],
        together=[(2, 19), (1, 600), (3, 900)],
        listed=[(2, 196), (1, 1)],
        streamed=[32, 1, 72, 92],
        keyed=[(2, 32), (2, 72), (2, 92), (1, 1)],
        blanks=[0],
        whole=[1885],
    )
    assert cli("check", "--codegen", "--update-lock")["ok"]
    first = None
    for hit in (False, True):
        reply = cli("--locked", "run", "pipeline.tlane", *expected)
        assert cli("status", reply["run_id"]) == reply
        print("Rust targets", len(expected), "leases", reply["leases"], "rows", reply["completed_rows"])
        if hit:
            assert (reply["leases"], reply["completed_rows"]) == (0, 0)
            assert reply["git_sha"] != first["git_sha"]
        else:
            assert reply["leases"] == 1 + 3 + 1 + len(expected), reply
            assert reply["completed_rows"] == 11 + sum(map(len, expected.values())), reply
            first = reply
        results = {}
        for name, numbers in expected.items():
            keyed = isinstance(numbers[0], tuple)
            fields = "k,value" if keyed else "value"
            rows = cli("sql", f'SELECT _pos, _id, {fields} FROM "pipeline.tlane:{name}" ORDER BY _pos')
            actual = [(r["k"], r["value"]) if keyed else r["value"] for r in rows]
            assert actual == numbers, (name, actual, numbers)
            assert [r["_pos"] for r in rows] == list(range(len(numbers)))
            assert len({r["_id"] for r in rows}) == len(numbers)
            results[name] = rows
        if hit:
            assert results == published
        else:
            published = results
    # Three rows followed by one preserves the total while violating both
    # vector calls. A failure at the second parent also leaves no live prefix.
    for target, reason in (("skewed", "expected exactly one result per input"),
                           ("interrupted", "failed after parent one")):
        name = f"pipeline.tlane:{target}"
        failed = cli("--locked", "run", name, code=1)
        assert failed["status"] == "failed" and reason in failed["error"], failed
        assert cli("status", failed["run_id"]) == failed
        assert cli("plan", name)["destination"] == reply["commit"]
        assert cli("sql", f'SELECT * FROM "{name}"', code=1)["error"]
        assert cli("sql", 'SELECT _pos,_id,value FROM "pipeline.tlane:expanded" ORDER BY _pos') == published["expanded"]
    print("Rust expansion, global and keyed grouping, cogroup, windows, ranks and vectors passed")


def test_ports(cli, repo):
    """Ports are positional. Their output lengths may differ by parent."""
    (repo / "adjust.rs").write_text("""
pub fn pair(x: i64) -> (i64,i64) { (x*x,x-1) }
pub fn vector(xs: Vec<i64>) -> Vec<(i64,i64)> {
    xs.into_iter().map(pair).collect()
}
pub fn pairs(x: i64) -> impl Iterator<Item=(i64,i64)> {
    (0..x).map(move |i| (x,i))
}
pub fn parts(x: i64) -> (Vec<i64>,Vec<i64>) {
    ((0..x).collect(), if x==0 { vec![9] } else { Vec::new() })
}
pub fn mix(x: i64) -> (Vec<i64>,i64) { (vec![x, x+2],x+1) }
pub fn total(xs: Vec<i64>) -> i64 { xs.iter().sum() }
pub fn split(xs: Vec<i64>) -> (Vec<i64>,Vec<i64>) {
    xs.into_iter().partition(|x| x%2==1)
}
pub fn bounds(xs: impl Iterator<Item=i64>) -> (i64,i64) {
    xs.fold((0,0),|(sum,n),x|(sum+x,n+1))
}
""")
    (repo / "pipeline.tlane").write_text("""
from "adjust.rs" import pair, vector, pairs, parts, mix, total, split, bounds
type Item { k:str, x:int }
let data: Item = [{k:"b",x:3},{k:"a",x:0},{k:"b",x:2},{k:"b",x:9}]
let t = [2,0,3,1]
let (sq,prev) = pair(t.value)
let (squares,previous) = vector(t.value, @batch<=3)
let (xs,indices) = pairs(t.value)
let (many,few) = parts(t.value)
let (mixed,step) = mix(t.value)
let sums = total(mixed.value)
let (odds,evens) = split(data.x group by data.k, @batch=2)
let (subtotal,size) = bounds(data.x group by data.k)
""")
    values = [2, 0, 3, 1]
    expected = dict(
        sq=[x*x for x in values], prev=[x-1 for x in values],
        squares=[x*x for x in values], previous=[x-1 for x in values],
        xs=[x for x in values for _ in range(x)],
        indices=[i for x in values for i in range(x)],
        many=[i for x in values for i in range(x)], few=[9],
        mixed=[[x,x+2] for x in values], step=[x+1 for x in values], sums=[2*x+2 for x in values],
        odds=[("b",3),("b",9)], evens=[("b",2),("a",0)],
        subtotal=[("b",14),("a",0)], size=[("b",3),("a",1)],
    )
    assert cli("check", "--codegen", "--update-lock")["ok"]
    first = None
    for hit in (False, True):
        reply = cli("--locked", "run", "pipeline.tlane", *expected)
        assert cli("status", reply["run_id"]) == reply
        print("Rust ports", len(expected), "leases", reply["leases"], "rows", reply["completed_rows"])
        if hit:
            assert (reply["leases"], reply["completed_rows"]) == (0, 0)
            assert reply["git_sha"] != first["git_sha"]
        else:
            assert reply["leases"] == 1 + 2 + 8, reply
            assert reply["completed_rows"] == 8 + sum(map(len, expected.values())), reply
            first = reply
        ids = {}
        for name, numbers in expected.items():
            keyed = isinstance(numbers[0], tuple)
            fields = "k,value" if keyed else "value"
            rows = cli("sql", f'SELECT _pos, _id, {fields} FROM "pipeline.tlane:{name}" ORDER BY _pos')
            actual = [(r["k"], r["value"]) if keyed else r["value"] for r in rows]
            assert actual == numbers, (name, actual, numbers)
            assert [r["_pos"] for r in rows] == list(range(len(numbers)))
            ids[name] = [r["_id"] for r in rows]
            assert len(set(ids[name])) == len(numbers)
        assert ids["sq"] == ids["prev"] == ids["squares"] == ids["previous"]
        assert ids["mixed"] == ids["step"] == ids["sums"] == ids["sq"]
        assert ids["xs"] == ids["indices"]
        assert ids["subtotal"] == ids["size"]
        if hit:
            assert ids == saved
        else:
            saved = ids


def test_native(binary, base):
    env = {k: v for k, v in os.environ.items() if not k.startswith("TL_")}
    env["RUSTUP_HOME"] = os.environ.get("RUSTUP_HOME", str(Path.home() / ".rustup"))
    env["HOME"] = str(base)
    env["GIT_CONFIG_NOSYSTEM"] = "1"
    if "TL_RS_WORKER_RLIB" in os.environ:
        env["TL_RS_WORKER_RLIB"] = os.environ["TL_RS_WORKER_RLIB"]
    repo = base / "checkout"
    repo.mkdir()
    target = "pipeline.tlane:score"

    def cli(*args, code=0):
        proc = subprocess.run(
            [binary, "--json", *args], env=env, cwd=repo, timeout=60, capture_output=True, text=True
        )
        assert proc.returncode == code, (args, proc)
        return json.loads(proc.stdout)

    def verify(expected):
        ids = None
        for name, numbers in expected.items():
            rows = cli("sql", f'SELECT _pos, _id, value FROM "pipeline.tlane:{name}" ORDER BY _pos')
            actual = [r["_id"] for r in rows]
            assert len(set(actual)) == len(numbers)
            if ids is None:
                ids = actual
            assert ids == actual
            for i, (row, value) in enumerate(zip(rows, numbers, strict=True)):
                assert type(row["value"]) is int and row["value"] == value and row["_pos"] == i
        return ids

    try:
        cli("init")
        (repo / "pipeline.tlane").write_text(
            'from "adjust.rs" import offset, twice\n'
            "let raw = [4, 2, 4, 9]\nlet shifted = offset(raw.value)\nlet score = twice(shifted.value)\n"
        )
        leaf = repo / "adjust.rs"
        source = "pub fn offset(x:i64)->i64 { x + 7 }\npub fn twice(x:i64)->i64 { x * 2 }\n"
        leaf.write_text(source)
        assert cli("check", "--codegen", "--update-lock")["ok"]
        assert cli("--locked", "check")["ok"]
        cold = cli("--locked", "run", target)
        assert (cold["leases"], cold["completed_rows"], cold["sequence"]) == (4, 12, 9), cold
        assert cli("status", cold["run_id"]) == cold
        expected = dict(raw=[4, 2, 4, 9], shifted=[11, 9, 11, 16], score=[22, 18, 22, 32])
        ids = verify(expected)
        hit = cli("--locked", "run", target)
        assert (hit["leases"], hit["completed_rows"], hit["sequence"]) == (0, 0, 1)
        assert hit["git_sha"] != cold["git_sha"]
        old = cli("plan", target)
        leaf.write_text(source.replace("x + 7", "x + missing"))
        assert cli("run", target, "--plan", old["plan_hash"], code=1)["error"] == "PlanStale"
        failed = cli("run", target, code=1)
        assert failed["status"] == "failed" and "compil" in failed["error"]
        assert str(base) not in failed["error"] and "missing" not in failed["error"]
        assert cli("plan", target)["destination"] == hit["commit"]
        assert verify(expected) == ids
        leaf.write_text(source.replace("x + 7", "x + 8"))
        dirty = cli("run", target)
        assert (dirty["leases"], dirty["completed_rows"], dirty["sequence"]) == (3, 8, 7)
        expected.update(shifted=[12, 10, 12, 17], score=[24, 20, 24, 34])
        assert verify(expected) == ids
        assert len({r["git_sha"] for r in (cold, hit, failed, dirty)}) == 4
        print("Rust build and dispatch passed cold, hit, stale preview, failed build and source edit")
        test_live(cli, repo)
        test_forms(cli, repo)
        test_ports(cli, repo)
        test_loop(cli, repo)
    finally:
        stop(repo / ".tensorlane" / "host.sock")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("run with assertions enabled")
    with tempfile.TemporaryDirectory() as work:
        test_native(Path(sys.argv[1]).resolve(strict=True), Path(work))
