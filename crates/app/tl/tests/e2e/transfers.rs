//! Branches that move between the stores of two projects.
use serde_json::json;

use crate::desk::{Desk, SQL};

#[test]
fn a_pulled_branch_is_worked_on_and_pushed_back() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.run("q.tlane:big --branch exp/a");
    let store = format!("file://{}", desk.root().join(".tensorlane").display());
    let other = desk.beside("other");
    other.tl(&format!("pull {store} exp/a")).ok();
    let source = format!("{SQL}let more = sql`SELECT id, m + 1 AS m FROM ${{big}}`\n");
    std::fs::write(other.root.join("q.tlane"), source).unwrap();
    let run = other.tl("--json run q.tlane:more --branch exp/a").json();
    assert_eq!(run["leases"], 1, "what was pulled is not computed again: {run}");
    other.tl(&format!("push exp/a --to {store}")).ok();
    let rows = desk.sql("SELECT m FROM \"q.tlane:more\"", &["--branch", "exp/a"]);
    assert_eq!(rows, json!([{"m": 51}]));

    other.tl(&format!("fetch {store} exp/a")).ok();
    assert!(other.tl("fetch https://example.com/x").code != 0);
}
