use tl_run::GitRevision;

#[test]
fn full_revisions_are_checked_and_canonical() {
    let lower = "ab".repeat(20);
    assert_eq!(GitRevision::parse(&lower.to_uppercase()).unwrap().as_str(), lower);
    for invalid in ["main".into(), "0".repeat(40), "z".repeat(40), "a".repeat(39), "b".repeat(41)] {
        assert!(GitRevision::parse(&invalid).is_err());
    }
}
