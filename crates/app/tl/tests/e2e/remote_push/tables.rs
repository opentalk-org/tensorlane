//! Some tables of a branch that a server has.
use super::*;
use crate::code::files;

#[test]
fn only_named_tables_of_a_server_reach_a_bucket() {
    for line in [
        "push c:audio/exp/v1 --to bucket:company q.tlane:big",
        "push exp/v1 --store c:audio --to bucket:company q.tlane:big",
        "push --store c:audio --branch exp/v1 --to bucket:company q.tlane:big",
    ] {
        let parties = Parties::new();
        parties.start("bucket:company");
        parties.tl(line, &[]).ok();
        assert_eq!(parties.rows("bucket:company", BIG), json!([{ "id": 2, "m": 50 }]));
        let refused = parties.tl("--store bucket:company --branch exp/v1 sql", &[RAW]).failed();
        assert!(refused.contains("no table q.tlane:raw"), "{refused}");
        parties.tl("code exp/v1 --store bucket:company --out ../code", &[]).ok();
        assert_eq!(files(&parties.desk.folder().join("code")), files(parties.desk.root()));
        parties.done();
    }
}

#[test]
fn a_part_of_a_branch_never_reaches_a_protected_one() {
    let parties = Parties::new();
    parties.start("bucket:company");
    let whole = "push c:audio/exp/v1 --to bucket:company";
    parties.tl(whole, &[]).ok();
    let scratch = parties.desk.beside("scratch");
    scratch.tl("branch").ok();
    let here = format!("--store {}", scratch.root.join(".tensorlane").display());
    parties.tl(&format!("pull c:audio exp/v1 {here}"), &[]).ok();
    let (bucket, head) = (&parties.bucket, "refs/heads/exp/v1");
    bucket.put(head, &protected(bucket.get(head)));
    let before = (bucket.keys(), bucket.get(head));
    let refused = parties.tl(&format!("{whole} q.tlane:big"), &[]).failed();
    assert!(refused.contains("is protected and takes no selected"), "{refused}");

    // Nor after a stop in a store where nothing is protected.
    for part in [vec!["q.tlane:big"], vec!["--slice", SLICE]] {
        let there = format!("push c:audio/exp/v1 --to file://{}", scratch.root.display());
        parties.tl(&there, &part).ok();
        let refused = parties.tl(&format!("push exp/v1 {here} --to bucket:company"), &[]).failed();
        assert!(refused.contains("uncommitted changes"), "{refused}");
    }
    assert_eq!((bucket.keys(), bucket.get(head)), before);
    parties.done();
}

#[test]
fn a_server_takes_no_tables_from_itself() {
    let parties = Parties::new();
    for (to, said) in [
        ("c:audio --branch next", "within the same store"),
        (
            &format!("file://{}", parties.desk.folder().join("state/stores/audio").display()),
            "within the same store",
        ),
        ("c:other", "a hosted project has no login for other stores"),
    ] {
        let refused = parties.tl(&format!("push c:audio/exp/v1 q.tlane:big --to {to}"), &[]).failed();
        assert!(refused.contains(said), "{to}: {refused}");
    }
    parties.done();
}
