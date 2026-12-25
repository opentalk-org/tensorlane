//! Callers limited to one table, some branches or one commit, over a project
//! with two tables that a real worker made.
use super::{fixture::Fixture, *};
use futures::TryStreamExt;
use std::sync::Arc;
use tl_api::{Change, Inspection, Maintenance, Query, Source, SubscribeRequest};
use tl_core::Set;
use tl_run::Scope;

const FLOW: &str =
    "let first = [1, 2, 3]\nlet second = [40, 50]\nlet both = sql`SELECT value + 1 AS n FROM ${first}`\n";
const SEEN: &str = "flow.tlane:first";
const HIDDEN: &str = "flow.tlane:second";

fn limited(f: &Fixture, change: impl FnOnce(&mut Scope)) -> Caller {
    let mut scope = (*Scope::everything()).clone();
    scope.code = false;
    change(&mut scope);
    Caller { principal: "limited".into(), scope: Arc::new(scope), ..f.caller.clone() }
}

fn query(statement: String) -> Query {
    Query { statement, parameters: Default::default() }
}

async fn rows(f: &Fixture, caller: &Caller, statement: String) -> Result<usize> {
    let mut result = f.owner.sql(caller, "main".into(), query(statement)).await?;
    let batches: Vec<_> = result.batches().try_collect().await?;
    Ok(batches.iter().map(|batch| batch.num_rows()).sum())
}

/// What is refused must be refused as such, not fail for another reason.
fn refused<T>(result: Result<T>, what: &str) {
    match result {
        Err(tl_core::Error::PermissionDenied(_)) => {}
        Err(other) => panic!("{what}: refused for another reason: {other}"),
        Ok(_) => panic!("{what}: allowed"),
    }
}

#[test]
fn one_table_is_all_that_a_narrowed_caller_reads() -> Result<()> {
    on_worker_stack(async {
        let f = Fixture::new(FLOW)?;
        let first = f.run(&[], "secret message").await?;
        f.write(&FLOW.replace("50", "60"));
        let head = f.run(&[], "second").await?;
        let caller = limited(&f, |s| s.tables = Some(Set::from([SEEN.into()])));

        assert_eq!(rows(&f, &caller, format!("SELECT * FROM \"{SEEN}\"")).await?, 3);
        for statement in [
            format!("SELECT * FROM \"{HIDDEN}\""),
            format!("SELECT * FROM \"{SEEN}\" a JOIN \"{HIDDEN}\" b ON true"),
            format!("WITH \"{SEEN}\" AS (SELECT * FROM \"{HIDDEN}\") SELECT * FROM \"{SEEN}\""),
            format!("SELECT (SELECT count(*) FROM \"{HIDDEN}\") FROM \"{SEEN}\""),
            format!("SELECT * FROM main.\"{HIDDEN}\""),
            format!("SELECT * FROM \"{first}\".\"{HIDDEN}\""),
            "SELECT * FROM commits".into(),
            "SELECT * FROM ops".into(),
        ] {
            refused(rows(&f, &caller, statement.clone()).await, &statement);
        }

        let schema = f.owner.schema(&caller, "main".into(), None).await?;
        assert_eq!(schema.tables.iter().map(|t| t.target.as_str()).collect::<Vec<_>>(), [SEEN]);
        assert!(f.owner.schema(&f.caller, "main".into(), None).await?.tables.len() >= 3);
        let page = f.owner.snapshot_tables(&caller, "main".into(), head.clone(), None).await?;
        assert_eq!(page.names, [SEEN]);

        let plan = f.owner.plan(&f.caller, f.plan(&[])?).await?;
        assert!(plan.nodes.iter().any(|n| n.name == HIDDEN), "{plan:?}");
        let plan = f.owner.plan(&caller, f.plan(&[])?).await?;
        assert!(!plan.nodes.is_empty() && !format!("{plan:?}").contains("second"), "{plan:?}");

        for text in [
            serde_json::to_string(&f.owner.log(&caller, "main".into(), None, 9)?.page()?).unwrap(),
            serde_json::to_string(&*f.owner.observe(&caller, "main", None)?.borrow()).unwrap(),
        ] {
            assert!(!text.contains("message") || !text.contains("secret message"), "{text}");
            assert!(!text.contains("second"), "{text}");
        }

        // Only `second` changed. All that `first` shows is its own metrics.
        let range = format!("{first}..{head}");
        for (caller, all) in [(&f.caller, true), (&caller, false)] {
            let mut diff = f.owner.maintenance(caller, Maintenance::Diff { range: range.clone() }).await?;
            let (mut operations, mut measured, mut lines) = (Set::new(), Set::new(), 0);
            while let Some(change) = diff.recv().await.transpose()? {
                match change {
                    Change::Metrics { lineage, .. } => drop(measured.insert(lineage)),
                    Change::Operation { lineage, .. } | Change::Output { lineage, .. } => {
                        operations.insert(lineage);
                    }
                    Change::Source(_) => lines += 1,
                    other => panic!("{other:?}"),
                }
            }
            assert_eq!(lines > 0, all, "the code of the project");
            assert_eq!(!operations.is_empty(), all, "{operations:?}");
            assert_eq!(measured.len() > 1, all, "{measured:?}");
        }

        let watch =
            |table: &str| SubscribeRequest { branch: "main".into(), table: table.into(), since: None };
        refused(f.owner.subscribe(&caller, watch(HIDDEN)).await, "subscribe");
        f.owner.subscribe(&caller, watch(SEEN)).await?;
        let read = Inspection {
            commit: head.clone(),
            live: false,
            block: Some(0),
            position: Some(0),
            trace: true,
            trace_column: None,
        };
        let select = || query(format!("SELECT * FROM \"{SEEN}\""));
        refused(f.owner.inspect(&caller, "main".into(), select(), Some(read)).await, "trace");
        refused(f.owner.doctor(&caller, "main").await, "doctor");
        refused(f.owner.resources(&caller), "resources");
        refused(f.owner.telemetry(&caller), "telemetry");
        refused(f.owner.branch_heads(&caller, "main"), "branch heads");
        refused(f.owner.storage_usage(&caller, "main".into()).await, "storage");
        refused(f.owner.maintenance(&caller, Maintenance::Pins).await, "pins");
        Ok(())
    })
}

#[test]
fn other_branches_and_new_code_stay_out_of_reach() -> Result<()> {
    on_worker_stack(async {
        let f = Fixture::new(FLOW)?;
        let first = f.run(&[], "first").await?;
        f.write(&FLOW.replace("[1, 2, 3]", "[1, 2, 3, 4]"));
        f.run(&[], "second").await?;
        let all = |version: &str| format!("SELECT * FROM {version}\"{SEEN}\"");

        // Commits of other branches cannot stand in for their names.
        let branch = limited(&f, |s| s.branches = Some(Set::from(["exp/*".into()])));
        refused(rows(&f, &branch, all("")).await, "another branch");
        refused(f.owner.sql(&branch, "exp/a".into(), query(all("main."))).await, "a qualified branch");
        let commit = all(&format!("\"{first}\"."));
        refused(f.owner.sql(&branch, "exp/a".into(), query(commit)).await, "a qualified commit");
        refused(f.owner.log(&branch, "main".into(), None, 1), "history");
        refused(f.owner.observe(&branch, "main", None), "runs");
        let run = f.owner.observe(&f.caller, "main", None)?.borrow().progress.run.clone();
        refused(f.owner.observe(&branch, "exp/a", Some(run.clone())), "a run by its ID");
        refused(f.owner.cancel(&branch, &run), "stopping a run by its ID");
        assert!(f.owner.refs(&branch)?.page()?.unwrap_or_default().is_empty());
        let mut plan = f.plan(&[])?;
        plan.branch = Some("main".into());
        refused(f.owner.plan(&branch, plan).await, "a plan");
        let every = limited(&f, |s| s.branches = Some(Set::from(["*".into()])));
        assert_eq!(rows(&f, &every, all("main.")).await?, 4);
        refused(rows(&f, &every, all(&format!("\"{first}\"."))).await, "a commit under any branch");

        // Code the project ran is its own; anything else is new.
        let runner = limited(&f, |_| {});
        let sha = f.owner.log(&f.caller, "main".into(), None, 1)?.page()?.pop().unwrap().git_sha;
        let ran = tl_run::GitRevision::parse(&sha)?;
        f.owner.freeze(&runner, Source::Commit(ran), &[]).await?;
        let tl_run::Preview::Tree(tree) = f.plan(&[])?.source else { panic!("expected a dirty checkout") };
        refused(f.owner.freeze(&runner, Source::Tree(tree), &[]).await.map(|_| ()), "a tree");
        let unknown = tl_run::GitRevision::parse(&"1".repeat(40))?;
        refused(f.owner.freeze(&runner, Source::Commit(unknown), &[]).await.map(|_| ()), "a commit");
        Ok(())
    })
}
