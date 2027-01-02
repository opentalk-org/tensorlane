//! What a branch takes of versions that came from another one.
use tl_tables::Tables;

use super::*;

/// Run on a branch of `rig`, perhaps from another version, and always with a commit.
async fn run(rig: &Rig, branch: &str, from: Option<&str>, git: GitRun) -> Result<String> {
    let (source, _) = sources(rig);
    let options = RunOptions { from: from.map(str::to_owned), trial: None };
    let order = by(caller(), vec![], git);
    let order = RunSubmission { branch: branch.into(), force_commit_on_hit: true, ..order };
    Ok(rig.engine.run_with(order, options, &source).await?.commit.unwrap())
}

async fn forward(rig: &Rig, from: &str) -> Result<Option<String>> {
    rig.engine.change_branch(&caller(), "main", &BranchChange::FastForward(from.into())).await
}

#[tokio::test(flavor = "multi_thread")]
async fn uncommitted_data_stays_so_on_its_way_over_other_branches() {
    let rig = Rig::with(|builder| builder.hosted(true));
    rig.append(&target(&sources(&rig).0, "numbers"), [1]).await;
    run(&rig, "main", None, clean("c0de")).await.unwrap();
    let head = rig.head().await;
    let unknown = GitRun::default();
    let [_, dirty, overridden] = unclean();
    for (i, git) in [dirty, overridden, unknown].into_iter().enumerate() {
        let (first, second, third) = (format!("exp/a{i}"), format!("exp/b{i}"), format!("exp/c{i}"));
        for branch in [&second, &third] {
            run(&rig, branch, Some("main"), clean("c0de")).await.unwrap();
        }
        run(&rig, &first, Some("main"), git.clone()).await.unwrap();
        // The newest version of the first branch is clean, but not all before it.
        run(&rig, &first, None, clean("c0de")).await.unwrap();
        for (branch, from) in [(&second, &first), (&third, &second)] {
            let id = run(&rig, branch, Some(from), clean("c0de")).await.unwrap();
            let known = rig.engine.stores().tables().read_commit(0, &id).await.unwrap().unwrap().git;
            assert_eq!(known.deps_overridden, git.deps_overridden);
            assert!(known.git_sha == "c0de" && (known.dirty_worktree || known.deps_overridden));
            denied(forward(&rig, branch).await);
            denied(run(&rig, "main", Some(branch), clean("c0de")).await);
        }
    }
    assert_eq!(rig.head().await, head);
    // What both branches have says nothing about the one that gets more.
    run(&rig, "exp/d", Some("exp/a0"), clean("c0de")).await.unwrap();
    let id = run(&rig, "exp/d", Some("exp/a0"), clean("c0de")).await.unwrap();
    let known = rig.engine.stores().tables().read_commit(0, &id).await.unwrap().unwrap().git;
    assert!(!known.dirty_worktree);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_version_that_is_gone_vouches_for_nothing() {
    let rig = Rig::with(|builder| builder.hosted(true));
    rig.append(&target(&sources(&rig).0, "numbers"), [1]).await;
    let old = run(&rig, "main", None, clean("c0de")).await.unwrap();
    run(&rig, "main", None, clean("c0de")).await.unwrap();
    let gone = run(&rig, "exp/a", Some("main"), unclean()[1].clone()).await.unwrap();
    run(&rig, "exp/a", None, clean("c0de")).await.unwrap();
    run(&rig, "exp/b", Some("main"), clean("c0de")).await.unwrap();
    let remove =
        |id: &str| std::fs::remove_file(rig.dir.path().join(format!("store/commits/{id}.cbor"))).unwrap();
    remove(&gone);
    // Another process, which never read it.
    let rig = Rig::reopen(rig.dir.clone(), Calls::usual(), |builder| builder.hosted(true));
    let lost = |result: Result<String>| assert!(matches!(result, Err(Error::VersionGone(_))), "{result:?}");
    lost(run(&rig, "main", Some("exp/a"), clean("c0de")).await);
    lost(run(&rig, "v1", Some("exp/a"), clean("c0de")).await);
    // Elsewhere it goes on, as a version that nobody vouches for.
    run(&rig, "exp/b", Some("exp/a"), clean("c0de")).await.unwrap();
    denied(forward(&rig, "exp/b").await);

    // One that both branches have does not matter.
    run(&rig, "exp/c", Some("main"), clean("c0de")).await.unwrap();
    std::fs::remove_file(rig.dir.path().join(format!("store/commits/{old}.cbor"))).unwrap();
    let rig = Rig::reopen(rig.dir.clone(), Calls::usual(), |builder| builder.hosted(true));
    forward(&rig, "exp/c").await.unwrap();
}
