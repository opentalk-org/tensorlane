"""Rust operations keep the rules of Python ones."""
from sdk_project import pipeline
from sdk_retry import invoke

from scenarios.streaming.replays import fail_once


def values(repo, table, columns="value"):
    rows = invoke(repo, "sql", f'SELECT {columns} FROM "flow.tlane:{table}" ORDER BY _pos')
    return [tuple(row.values()) if len(row) > 1 else row["value"] for row in rows]


def test_a_rust_panic_fails_only_its_row(repo, tmp_path):
    broken = tmp_path / "broken"
    broken.touch()
    (repo / "ops.rs").write_text(f"""
fn check(x: i64) {{
    if x % 4 == 3 && std::path::Path::new("{broken}").exists() {{ panic!("bad row {{x}}") }}
}}
pub fn single(x: i64) -> i64 {{ check(x); x * 10 }}
pub fn vector(xs: Vec<i64>) -> Vec<i64> {{ xs.iter().map(|&x| {{ check(x); x * 10 }}).collect() }}
""")
    pipeline(repo, f"""
from "ops.rs" import single, vector
let numbers = {list(range(10))}
let one = single(numbers.value)
let many = vector(numbers.value, @batch<=4)
""")
    run = invoke(repo, "run", "flow.tlane", status=3)
    assert (run["status"], run["failed_rows"]) == ("partial", 4)
    messages = [row["message"] for row in invoke(repo, "sql", "SELECT message FROM errors")]
    assert sorted("bad row 3" in m or "bad row 7" in m for m in messages) == [True] * 4, messages
    broken.unlink()
    assert invoke(repo, "retry")["status"] == "succeeded"
    for name in ("one", "many"):
        assert values(repo, name) == [x * 10 for x in range(10)]


def test_rust_groups_by_a_timestamp_and_returns_a_plain_tensor(repo):
    (repo / "ops.rs").write_text("""
mod types;
pub fn total(xs: Vec<i64>) -> i64 { xs.iter().sum() }
pub fn pack(x: i64) -> types::Packet {
    types::Packet { n: x, data: (0..x).map(|i| i as f64).collect() }
}
""")
    pipeline(repo, """
from "ops.rs" import total, pack
type Packet { n: int, data: tensor }
type Event { at: timestamp, x: int }
let typed: Event = [
  { at: "2024-01-01T00:00:00Z", x: 1 },
  { at: "2024-01-02T00:00:00Z", x: 10 },
  { at: "2024-01-01T00:00:00Z", x: 2 },
]
let sums = total(typed.x group by typed.at)
let packets = pack(typed.x)
""")
    invoke(repo, "check", "--codegen", "--update-lock")
    assert invoke(repo, "run", "flow.tlane")["status"] == "succeeded"
    assert values(repo, "sums") == [3, 10]
    assert values(repo, "packets", "n, data") == [(n, [float(i) for i in range(n)]) for n in (1, 10, 2)]


def test_a_rust_stream_is_tried_again(repo):
    # A call that had read an iterator or yielded a row got only one attempt.
    with fail_once() as service:
        port = service.split("127.0.0.1", 1)[1].split(",")[1].split(")")[0].strip()
        (repo / "ops.rs").write_text("""
fn visit(name: &str) {
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.send_to(name.as_bytes(), ("127.0.0.1", PORT)).unwrap();
    let mut reply = [0; 9];
    let size = socket.recv(&mut reply).unwrap();
    if &reply[..size] == b"fail" { panic!("not yet") }
}
pub fn total(xs: impl Iterator<Item = i64>) -> i64 {
    let sum = xs.sum();
    visit("total");
    sum
}
pub fn early(xs: impl Iterator<Item = i64>) -> i64 {
    let sum = xs.take(2).sum();
    visit("early");
    sum
}
pub fn repeat(n: i64) -> impl Iterator<Item = i64> {
    (0..3).map(move |i| {
        if i == 2 { visit("repeat") }
        n * 10 + i
    })
}
""".replace("PORT", port))
        pipeline(repo, """
from "ops.rs" import total, early, repeat
let numbers = [1, 2, 3]
let all = total(numbers.value group all)
let some = early(numbers.value group all)
let many = repeat(numbers.value)
tune all { retries = 3 }
tune some { retries = 3 }
tune many { retries = 3 }
""")
        run = invoke(repo, "run", "flow.tlane")
        assert run["status"] == "succeeded", run
        assert [values(repo, name) for name in ("all", "some")] == [[6], [3]]
        assert values(repo, "many") == [n * 10 + i for n in (1, 2, 3) for i in range(3)]
