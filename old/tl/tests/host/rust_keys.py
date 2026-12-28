"""Rust emitted keys, broadcast side lists and global calls on empty input."""

PIPELINE = """
type Chunk { section_id: str, body: str }
from "sections.rs" import split_sections, measure, priced, total
let notes = [NOTES]
let chunks = split_sections(notes.value, @key="section_id")
let sizes = measure(chunks.body)
let tiers = [10, 50]
let amounts = [5, 20, 70]
let tiered = priced(amounts.value, broadcast(tiers.value))
let nothing: int = []
let untiered = priced(amounts.value, broadcast(nothing.value))
let empty_total = total(nothing.value group all)
"""

SOURCE = """
mod types;
use types::Chunk;
pub fn split_sections(text: String) -> Vec<Chunk> {
    text.split('|')
        .map(|part| {
            let (id, body) = part.split_once(':').expect("section");
            Chunk { section_id: id.into(), body: body.into() }
        })
        .collect()
}
pub fn measure(body: String) -> i64 { body.len() as i64 }
pub fn priced(amount: i64, tiers: Vec<i64>) -> i64 {
    amount * 100 + tiers.iter().filter(|t| amount >= **t).count() as i64
}
pub fn total(xs: Vec<i64>) -> i64 { xs.iter().sum() }
"""

TARGETS = ("pipeline.tlane", "chunks", "sizes", "tiered", "untiered", "empty_total")


def test_keys(cli, repo, stop):
    def write(notes):
        (repo / "pipeline.tlane").write_text(PIPELINE.replace("NOTES", notes))

    def rows(name, *fields):
        query = f'SELECT _id, {", ".join(fields)} FROM "pipeline.tlane:{name}" ORDER BY _pos'
        return [(r["_id"], *(r[f] for f in fields)) for r in cli("sql", query)]

    (repo / "sections.rs").write_text(SOURCE)
    write('"intro:hi|body:bye", "intro:solo"')
    assert cli("check", "--codegen", "--update-lock")["ok"]
    assert cli("--locked", "run", *TARGETS)["status"] == "succeeded"
    before = rows("chunks", "section_id", "body")
    # Two parents may each emit "intro". Keyed children align with their maps.
    assert [r[1:] for r in before] == [("intro", "hi"), ("body", "bye"), ("intro", "solo")]
    assert [r[0] for r in rows("sizes", "value")] == [r[0] for r in before]
    assert [r[1] for r in rows("sizes", "value")] == [2, 3, 4]
    assert [r[1] for r in rows("tiered", "value")] == [500, 2001, 7002]
    # An empty broadcast is an empty list; a global call runs once on empty input.
    assert [r[1] for r in rows("untiered", "value")] == [500, 2000, 7000]
    assert [r[1] for r in rows("empty_total", "value")] == [0]
    stop(repo / ".tensorlane" / "host.sock")
    assert cli("--locked", "run", *TARGETS)["leases"] == 0

    # Literal rows are identified by content: an edit may give new IDs to the
    # edited list's rows. Unrelated targets keep their rows and run nothing.
    unrelated = {name: rows(name, "value") for name in ("tiered", "untiered", "empty_total")}
    write('"preface:ok|intro:hi|body:bye", "intro:solo"')
    assert cli("check", "--update-lock")["ok"]
    assert cli("--locked", "run", "pipeline.tlane", *unrelated)["leases"] == 0
    assert {name: rows(name, "value") for name in unrelated} == unrelated
    assert cli("--locked", "run", *TARGETS)["status"] == "succeeded"
    after = rows("chunks", "section_id", "body")
    assert [r[1:] for r in after] == [("preface", "ok")] + [r[1:] for r in before]
    sizes = rows("sizes", "value")
    assert [r[0] for r in sizes] == [r[0] for r in after]
    assert [r[1] for r in sizes] == [2, 2, 3, 4]

    # One parent emitting the same key twice must fail without publishing.
    write('"intro:hi|intro:again", "intro:solo"')
    assert cli("check", "--update-lock")["ok"]
    failed = cli("--locked", "run", *TARGETS, code=1)
    assert failed["status"] == "failed"
    assert [r[1:] for r in rows("chunks", "section_id", "body")] == [r[1:] for r in after]
    print("Rust emitted keys, broadcast and empty global calls passed")
