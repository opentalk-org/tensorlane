//! Making, checking and formatting a project, which needs no store.
use crate::desk::{Desk, SQL};

#[test]
fn a_fresh_project_is_checked_and_formatted() {
    let desk = Desk::new();
    assert!(desk.root().join("tl.toml").is_file() && desk.root().join("pipeline.tlane").is_file());
    desk.write("q.tlane", SQL);
    desk.tl("fmt").ok();
    assert_eq!(desk.tl("--json check").json()["ok"], true);
    desk.write("b.tlane", "let   raw=[1,2]\n");
    assert_eq!(desk.tl("fmt --check").code, 1);
    assert_eq!(desk.tl("--json fmt").json()["changed"][0], "b.tlane");
    assert_eq!(desk.tl("fmt --check").code, 0);
    desk.write("b.tlane", "let x = nothing.value\n");
    assert_eq!(desk.tl("check").code, 1);
    assert!(!desk.root().join(".tensorlane").exists(), "no tool may create a store");
}
