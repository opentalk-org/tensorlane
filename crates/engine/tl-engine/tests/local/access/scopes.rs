//! Tokens for some tables, whatever else they allow, and collections whose reasons changed.
use tl_core::Error;
use tl_tables::Tables;
use tl_types::GcMode;

use super::*;

/// A caller with this permission alone, for this table.
fn only(permission: Permission, table: &str) -> Caller {
    let granted = Set::from([permission.name()]);
    limited(|scope| (scope.tables, scope.granted) = (names(&[table]), Some(granted)))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_without_reading_still_keeps_to_its_tables() {
    let rig = Rig::new();
    let (source, _) = sources(&rig);
    rig.append(&target(&source, "numbers"), [1]).await;
    rig.run(&source).await;
    // The breakdown is about the whole store.
    denied(rig.engine.storage_breakdown(&only(Permission::Storage, "a.tlane:a"), "main").await);
    let branches = limited(|scope| scope.branches = names(&["main"]));
    denied(rig.engine.storage_breakdown(&branches, "main").await);
    assert!(rig.engine.storage_breakdown(&caller(), "main").await.is_ok());

    let by = only(Permission::Branches, "a.tlane:a");
    for hidden in ["a.tlane:b", "a.tlane:b.value", "a.tlane:numbers.x", "a.tlane:unknown"] {
        denied(rig.engine.pin(&by, "main", Some(hidden)).await);
    }
    assert_eq!(rig.engine.pins(&caller()).await.unwrap().len(), 0);
    for shown in ["a.tlane:a", "a.tlane:a.value"] {
        let (_, pin) = rig.engine.pin(&by, "main", Some(shown)).await.unwrap();
        assert_eq!(pin.canonical_path.as_deref(), Some(shown));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pin_is_removed_only_by_those_who_could_have_made_it() {
    let rig = Rig::new();
    let (source, _) = sources(&rig);
    rig.run(&source).await;
    let pin = async |table: Option<&str>| rig.engine.pin(&caller(), "main", table).await.unwrap().0;
    let (hidden, column) = (pin(Some("a.tlane:b")).await, pin(Some("a.tlane:b.value")).await);
    let whole = pin(None).await;
    let shown = [pin(Some("a.tlane:a")).await, pin(Some("a.tlane:a.value")).await];
    let by = only(Permission::Branches, "a.tlane:a");
    for id in [&hidden, &column, &whole] {
        denied(rig.engine.unpin(&by, id).await);
    }
    assert_eq!(rig.engine.pins(&caller()).await.unwrap().len(), 5);
    for id in &shown {
        assert!(rig.engine.unpin(&by, id).await.unwrap());
        assert!(!rig.engine.unpin(&by, id).await.unwrap());
    }
    // So it makes none of a whole version either, and learns nothing of the run behind it.
    denied(rig.engine.pin(&by, "main", None).await);
    let (id, pin) = rig.engine.pin(&by, "main", Some("a.tlane:a")).await.unwrap();
    assert_eq!(pin.run_id, "");
    let known =
        rig.engine.pins(&caller()).await.unwrap().into_iter().find(|(other, _)| *other == id).unwrap();
    assert!(!known.1.run_id.is_empty(), "the store knows it");
    assert!(rig.engine.unpin(&by, &id).await.unwrap());
    // A token for branches that names no tables has no such limit.
    let branches = only(Permission::Branches, "");
    let mut scope = (*branches.scope).clone();
    scope.tables = names(&[]);
    let branches = Caller { scope: Arc::new(scope), ..branches };
    let (own, pin) = rig.engine.pin(&branches, "main", None).await.unwrap();
    assert_eq!(pin.run_id, "");
    for id in [&hidden, &whole, &own] {
        assert!(rig.engine.unpin(&branches, id).await.unwrap());
    }
    assert!(rig.engine.unpin(&caller(), &column).await.unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plan_tells_nothing_of_hidden_versions() {
    let rig = Rig::new();
    let (source, _) = sources(&rig);
    let past = |branch: &str| {
        compile(&rig.engine, &format!("{SOURCE}let old = a@\"{branch}\"\nlet c = slow(old.value)\n"))
    };
    rig.engine.run(RunSubmission { branch: "past".into(), ..submission(None) }, &source).await.unwrap();
    let plan = async |tables: &[&str], source: &Compilation, table: &str| {
        let reader = limited(|scope| scope.tables = names(tables));
        rig.engine.plan(&reader, source, "main", &[target(source, table)], None).await
    };
    let known = past("past");
    // Its own table is allowed, but not the one that this reads from the other branch.
    denied(plan(&["a.tlane:c", "a.tlane:old"], &known, "c").await);
    assert!(plan(&["a.tlane:c", "a.tlane:old", "a.tlane:a"], &known, "c").await.is_ok());
    // A run shows nobody what it reads.
    let runs = limited(|scope| scope.runs = names(&["a.tlane:c"]));
    let run = rig.engine.run(by(runs, vec![target(&known, "c")], GitRun::default()), &known).await.unwrap();
    assert_eq!(run.status, RunStatus::Succeeded);

    // Nobody learns whether a version exists by asking for a table that they may not have.
    let unknown = past("nowhere");
    denied(plan(&["a.tlane:a"], &unknown, "c").await);
    let all = rig.engine.plan(&caller(), &unknown, "main", &[target(&unknown, "c")], None).await;
    assert!(!matches!(all, Ok(_) | Err(Error::PermissionDenied(_))), "{all:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_retry_is_for_those_who_may_know_the_run_and_its_start() {
    let rig = Rig::new();
    let (source, a) = sources(&rig);
    let seed = RunSubmission { branch: "hidden".into(), ..submission(None) };
    rig.engine.run(seed, &source).await.unwrap();
    rig.append(&target(&source, "numbers"), [1]).await;
    rig.calls.set("double", |_| Err(Error::Call("secret 17".into())));
    let failed = rig.engine.run(by(caller(), vec![a.clone()], GitRun::default()), &source).await.unwrap();
    assert_ne!(failed.status, RunStatus::Succeeded);
    let retry = |caller: Caller, run_id: &str, filter: Option<&str>| RetryRequest {
        caller,
        branch: "main".into(),
        run_id: run_id.into(),
        only_errors: false,
        filter: filter.map(str::to_owned),
        new_run: None,
        secrets: Default::default(),
    };
    let other =
        || limited(|scope| (scope.tables, scope.runs) = (names(&["a.tlane:b"]), names(&["a.tlane:b"])));
    // Not even a filter, which would tell what the errors say.
    for filter in [None, Some("message LIKE '%17%'"), Some("no filter at all")] {
        denied(rig.engine.retry(retry(other(), &failed.run_id, filter), &source).await);
    }

    // A run of another branch that started from a version of the hidden one.
    let sub = RunSubmission { branch: "work".into(), ..by(caller(), vec![], GitRun::default()) };
    let options = RunOptions { from: Some("hidden".into()), trial: None };
    let work = compile(
        &rig.engine,
        &format!("{SOURCE}let c = picky(numbers.x)\nlet one = [1]\nlet d = double(one.value)\n"),
    );
    let failed = rig.engine.run_with(sub, options, &work).await.unwrap();
    assert_ne!(failed.status, RunStatus::Succeeded);
    rig.calls.set("double", |x| Ok(vec![x * 2]));
    let on_work = |caller| RetryRequest { branch: "work".into(), ..retry(caller, &failed.run_id, None) };
    let limited = limited(|scope| scope.branches = names(&["work"]));
    denied(rig.engine.retry(on_work(limited), &work).await);
    let done = rig.engine.retry(on_work(caller()), &work).await.unwrap();
    assert_eq!(done.status, RunStatus::Succeeded);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_previewed_collection_is_stale_after_any_change_of_its_reasons() {
    let rig = Rig::new();
    let (source, _) = sources(&rig);
    rig.run(&source).await;
    let refs = rig.engine.stores().refs();
    let stamp = async || rig.engine.gc_stamp(&caller()).await.unwrap();
    let mut stamps = vec![stamp().await];
    assert_eq!(stamp().await, stamps[0]);
    protect(&rig, "main").await;
    stamps.push(stamp().await);
    // The same content again, as after a change and its reversal.
    protect(&rig, "main").await;
    stamps.push(stamp().await);
    let rules = GcPolicy { keep_history: 7, ..GcPolicy::default() };
    let body = serde_json::to_vec(&rules).unwrap();
    assert!(refs.cas(RefKeys::config(), None, Some(body.into())).await.unwrap());
    stamps.push(stamp().await);
    rig.engine.pin(&caller(), "main", None).await.unwrap();
    stamps.push(stamp().await);
    assert_eq!(stamps.iter().collect::<Set<_>>().len(), stamps.len(), "{stamps:?}");
    let collect =
        async |stamp| rig.engine.gc_with(&caller(), GcMode::Manual, false, &rules, Some(stamp)).await;
    for old in &stamps[..4] {
        assert!(matches!(collect(*old).await, Err(Error::PlanStale)));
    }
    assert!(collect(stamps[4]).await.is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_project_keeps_uncommitted_code_and_data_off_its_own_branches() {
    let rig = Rig::new();
    let (source, _) = sources(&rig);
    let strict = || caller().committing("release");
    let [_, dirty, _] = unclean();
    let run = async |caller: Caller, branch: &str, from: Option<&str>, git: &GitRun| {
        let options = RunOptions { from: from.map(str::to_owned), trial: None };
        let order = by(caller, vec![], git.clone());
        let order = RunSubmission { branch: branch.into(), force_commit_on_hit: true, ..order };
        rig.engine.run_with(order, options, &source).await
    };
    rig.append(&target(&source, "numbers"), [1]).await;
    denied(run(strict(), "release", Some("main"), &dirty).await);
    run(strict(), "release", Some("main"), &clean("c0de")).await.unwrap();
    rig.append(&target(&source, "numbers"), [2]).await;
    run(strict(), "exp", Some("main"), &dirty).await.unwrap();
    let head = async |branch: &str| rig.engine.stores().tables().resolve_head(branch).await.unwrap().0;
    let before = head("release").await;
    // Code that is committed brings no data that is not, neither to a branch nor to a new one.
    denied(run(strict(), "release", Some("exp"), &clean("c0de")).await);
    denied(run(caller().committing("new"), "new", Some("exp"), &clean("c0de")).await);
    denied(rig.engine.plan_with_from(&strict(), &source, "release", &[], None, Some("exp")).await);
    let forward = BranchChange::FastForward("exp".into());
    denied(rig.engine.change_branch(&caller().committing("main"), "main", &forward).await);
    assert_eq!(head("release").await, before);

    // Versions that the branch has already are none that it gets.
    run(caller(), "old", Some("exp"), &clean("c0de")).await.unwrap();
    run(caller(), "fork", Some("old"), &clean("c0de")).await.unwrap();
    let own = || caller().committing("old");
    run(own(), "old", None, &clean("c0de")).await.unwrap();
    let (old, fork) = (head("old").await, head("fork").await);
    assert_ne!(old, fork, "each has a commit of its own");
    run(own(), "old", Some("fork"), &clean("c0de")).await.unwrap();
    denied(run(strict(), "release", Some("fork"), &clean("c0de")).await);
}
