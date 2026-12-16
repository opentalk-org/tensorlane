use serde_json::{Value, from_str, from_value};
use tl_run::{GitRevision, GitRun};

#[test]
fn manifest_and_job_name_the_same_full_revision() {
    let fixture: Value = from_str(include_str!("../../../contracts/planning/cached.json")).unwrap();
    let base: GitRun = from_value(fixture["base"].clone()).unwrap();
    let job: Value = from_str(include_str!("../../../contracts/execution/expand.json")).unwrap();
    let revision = GitRevision::parse(&base.git_sha.to_uppercase()).unwrap();
    assert_eq!(revision.as_str(), job["git_sha"]);
    assert_eq!(base.run_id, job["lease"]["run"]);
}
