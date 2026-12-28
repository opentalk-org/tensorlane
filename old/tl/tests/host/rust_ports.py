"""Rust producers must expose their port streams before the next parent."""
import socket


def test_open_ports(cli, repo):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(10)
        address = f"127.0.0.1:{control.getsockname()[1]}"
        (repo / "ports.rs").write_text("""
pub fn numbers() -> impl Iterator<Item=i64> {
    [11,12].into_iter().map(|x| {
        if x == 12 {
            let gate = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            gate.set_read_timeout(Some(std::time::Duration::from_secs(12))).unwrap();
            gate.send_to(b"hold", "ADDRESS").unwrap();
            let mut cmd = [0];
            gate.recv(&mut cmd).expect("input not consumed");
            assert_eq!(cmd, [1]);
        }
        x
    })
}
pub fn pairs() -> impl Iterator<Item=(i64,i64)> {
    split(numbers())
}
pub fn split(xs: impl Iterator<Item=i64>) -> impl Iterator<Item=(i64,i64)> {
    xs.map(|x| (x,x+90))
}
pub fn expand(x:i64) -> impl Iterator<Item=(i64,i64)> {
    [(x,x+90)].into_iter()
}
pub fn sum(xs: impl Iterator<Item=i64>) -> i64 {
    xs.inspect(|x| if *x == 11 || *x == 101 {
        std::net::UdpSocket::bind("127.0.0.1:0").unwrap()
            .send_to(x.to_string().as_bytes(), "ADDRESS").unwrap();
    }).sum()
}
""".replace("ADDRESS", address))
        cases = {"direct": "pairs()", "split":"split(raw.value group all)", "expand":"expand(raw.value)"}
        for branch, call in cases.items():
            raw = "" if branch == "direct" else "let raw = numbers()"
            (repo/"pipeline.tlane").write_text(f"""
from "ports.rs" import numbers, pairs, split, expand, sum
{raw}
let (xs,ys) = {call}
let answer_x = sum(xs.value group all)
let answer_y = sum(ys.value group all)
""")
            assert cli("check", "--codegen", "--update-lock")["ok"]
            run = ("--locked","run","pipeline.tlane","answer_x","answer_y","--branch",f"ports-{branch}")
            rid = cli(*run,"--detach")["run_id"]
            packets = {}
            try:
                for _ in range(3):
                    tag, peer = control.recvfrom(8)
                    packets[tag] = peer
                assert set(packets) == {b"hold",b"11",b"101"}
                status = cli("status", rid, "--workers")
                assert sum(status["workers"].values()) == 3+bool(raw)
            except TimeoutError:
                raise AssertionError((branch,packets,cli("status",rid,"--workers")))
            finally:
                if b"hold" in packets:
                    control.sendto(bytes([1]),packets[b"hold"])
            done = cli("wait", rid)
            assert done["status"] == "succeeded", done
            print("live Rust ports", branch, done["leases"], done["completed_rows"], flush=True)
            assert done["completed_rows"] == 6+2*bool(raw)
            for name,total in (("x",23),("y",203)):
                answer = cli("sql", f'select value from "pipeline.tlane:answer_{name}"', "--branch", f"ports-{branch}")
                assert answer == [{"value": total}]
            hit = cli(*run)
            assert hit["leases"] == hit["completed_rows"] == 0
