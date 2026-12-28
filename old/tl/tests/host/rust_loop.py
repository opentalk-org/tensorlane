"""Rust maps and reductions in a pinned loop, across a real worker failure."""
from contextlib import closing
import json
import socket
import sqlite3


def seal(repo, run):
    path = repo / ".tensorlane/catalog/catalog.sqlite"
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        def read(table, key):
            (body,) = db.execute(f"SELECT body FROM {table} WHERE id=?", [key]).fetchone()
            return json.loads(body)

        record = read("runs", run["run_id"])
        ((unit, root),) = read("pages", record["loops"])["Leaf"].items()
        ring = read("pages", root)
        (checkpoint,) = read("pages", ring["slots"])["Leaf"].values()
        state = read("pages", checkpoint)
        assert state["unit"] == unit and state["iteration"] == ring["sealed"]
        return checkpoint, state


def test_loop(cli, repo):
    target = "pipeline.tlane:series"
    sql = f'SELECT value, _pos, _id FROM "{target}" ORDER BY _pos'
    (repo / "pipeline.tlane").write_text("""
from "mapper.rs" import twice
from "fold.rs" import total
let seed = [1]
let series = loop(max_iters=5) until next_value.value >= 30 {
    let history = [...seed, ...next_value]
    let mapped = twice(history.value)
    let next_value = total(mapped.value group all)
    return history
}
tune series { keep_checkpoints = 1 }
""")
    mapper = repo / "mapper.rs"
    source = "pub fn twice(x:i64)->i64 { x*2 }"
    mapper.write_text(source)
    fold = repo / "fold.rs"
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as events:
        events.bind(("127.0.0.1", 0))
        events.settimeout(4)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
            gate.bind(("127.0.0.1", 0))
            reducer = """
pub fn total(xs: Vec<i64>) -> i64 {
    let n: i64 = xs.into_iter().sum();
    let out = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    out.send_to(&[n as u8], "127.0.0.1:EVENTS").unwrap();
    if n == 14 {
        let _gate = std::net::UdpSocket::bind("127.0.0.1:GATE").unwrap();
    }
    n
}
""".replace("EVENTS", str(events.getsockname()[1])).replace("GATE", str(gate.getsockname()[1]))
            fold.write_text(reducer)
            assert cli("check", "--codegen", "--update-lock")["ok"]
            failed = cli("--locked", "run", target, code=1)
            assert failed["status"] == "failed" and failed["leases"] == 4, failed
            assert [events.recv(1)[0] for _ in range(3)] == [2, 6, 14]
        checkpoint, state = seal(repo, failed)
        assert state["iteration"] == 2, state
        mapper.write_text("invalid working copy")
        fold.write_text("invalid working copy")
        retry = cli("retry", "--workers", "1")
        assert retry["retry_of"] == failed["run_id"]
        assert [events.recv(1)[0] for _ in range(2)] == [14, 30]
        assert seal(repo, failed) == (checkpoint, state)
        result = cli("sql", sql)
        expected = [1]
        for _ in range(4):
            expected = [1, sum(2 * x for x in expected)]
        assert [r["value"] for r in result] == expected, result
        assert [r["_pos"] for r in result] == [0, 1]
        assert len({r["_id"] for r in result}) == 2
        mapper.write_text(source)
        fold.write_text(reducer)
        hit = cli("--locked", "run", target)
        assert hit["leases"] == hit["completed_rows"] == 0
        assert cli("sql", sql) == result
        events.setblocking(False)
        try:
            extra = events.recv(1)
        except BlockingIOError:
            pass
        else:
            raise AssertionError(extra)
    print("Rust loop failed at 14 after seal 2, restored 14,30 under the pinned sources, hit 0/0")
