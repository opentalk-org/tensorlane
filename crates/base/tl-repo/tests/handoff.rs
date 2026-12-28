use tl_run::{GitRevision, GitRun};

#[test]
fn run_metadata_carries_a_full_revision_to_snapshot_readers() {
    let sha = "0123456789abcdef0123456789abcdef01234567";
    let run = GitRun { run_id: "run-19".into(), git_sha: sha.to_uppercase(), ..Default::default() };
    let mut metadata = serde_json::to_value(&run).unwrap();
    let archived: GitRun = serde_json::from_value(metadata.clone()).unwrap();
    assert_eq!(archived.run_id, run.run_id);
    assert_eq!(GitRevision::parse(&archived.git_sha).unwrap().as_str(), sha);
    metadata["git_sha"] = sha[..8].into();
    let shortened: GitRun = serde_json::from_value(metadata).unwrap();
    assert!(GitRevision::parse(&shortened.git_sha).is_err());
}
