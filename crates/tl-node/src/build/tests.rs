use super::*;
use crate::assignment;
use tl_core::Map;
use tl_graph::ComputeShape;
use tl_repo::{Capture, GitRepository, Repository, RunHistory};
use tl_run::GitRevision;

#[tokio::test]
async fn reject_mismatched_builds_before_starting_any_process() -> Result<()> {
    let temp = TempDir::new().unwrap();
    let root = tl_repo::init(temp.path())?;
    std::fs::write(root.join("leaf.rs"), "pub fn op() -> i64 { 7 }").unwrap();
    let mut repo = GitRepository::open(&root)?;
    let tree = repo.working_tree(&Map::new())?;
    let run = repo
        .capture(&tree, Capture { run: "run-19".into(), message: "rust".into(), deps_overridden: false })?;
    let revision = GitRevision::parse(&run.git_sha)?;
    let snapshot = Arc::new(repo.at_commit(&revision, &Map::new())?);
    let (_stop, cancelled) = watch::channel(true);
    for failure in ["abi", "revision", "input", "capacity", "authorization", "cancel"] {
        let mut job = assignment::assignment(ComputeShape::Expand1ToN);
        let mut request = RustSource {
            entry: "leaf.rs".into(),
            inputs: Map::from([("leaf.rs".into(), digest("rust-input", ["pub fn op() -> i64 { 7 }"]))]),
            wrapper: "fn main() {}".into(),
        };
        let build_key = request.key()?;
        let mut abi = RustSource::ABI.to_owned();
        job.git_sha = revision.clone();
        job.resources.disk_bytes = 1 << 20;
        match failure {
            "abi" => abi.push('x'),
            "revision" => job.git_sha = GitRevision::parse(assignment::REVISION)?,
            "input" => request.wrapper.push(' '),
            "capacity" => job.resources.disk_bytes = 0,
            "authorization" => job.lease.authorization.clear(),
            _ => {}
        }
        job.task = JobTask::Build { build_key, abi };
        let message =
            build(Arc::new(job), snapshot.clone(), request, cancelled.clone()).await.unwrap_err().to_string();
        let expected = match failure {
            "authorization" => "incomplete lease identity",
            "cancel" => "lease revoked",
            _ => "differs from its grant",
        };
        assert!(message.contains(expected), "accepted {failure} before cancellation: {message}");
    }
    Ok(())
}
