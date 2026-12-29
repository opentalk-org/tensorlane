//! Queries over tables, versions and the 13 system tables.
use std::sync::Arc;
use std::time::Duration;

use futures_util::TryStreamExt;
use tl_api::{Inspection, Query, Snapshot};
use tl_core::{Error, Result};
use tl_engine::{Engine, RunSubmission};
use tl_refs::RefKeys;
use tl_run::{Caller, GitRun, Scope};
use tl_tables::EditOp;

use crate::rig::{Rig, caller, compile, integers, numbers as numbers_of, soon, submission, target};

const SOURCE: &str = "external numbers: { x: int }
let a = double(numbers.x)
let b = inc(a.value)
let wide = numbers extend { y = double(numbers.x) }
";

#[tokio::test(flavor = "multi_thread")]
async fn queries_join_tables_and_versions() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    let empty = rig.run(&source).await.commit.unwrap();
    rig.append(&target(&source, "numbers"), [1, 2, 3]).await;
    rig.run(&source).await;
    assert_eq!(rig.ints("SELECT y FROM \"a.tlane:wide\" WHERE x > 1 ORDER BY x").await, [4, 6]);
    let joined =
        "SELECT b.value FROM \"a.tlane:a\" a JOIN \"a.tlane:b\" b ON a._pos = b._pos WHERE a.value = 4";
    assert_eq!(rig.ints(joined).await, [5]);
    let versions = format!(
        "SELECT (SELECT count(*) FROM \"a.tlane:a\" FOR VERSION AS OF '{empty}') + count(*) FROM \"main\".\"a.tlane:a\""
    );
    assert_eq!(rig.ints(&versions).await, [3]);
    let missing = rig.try_sql("SELECT * FROM \"a.tlane:nothing\"").await.unwrap_err();
    assert!(matches!(missing, Error::Schema(_)), "{missing}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_id_reads_that_version_only() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    rig.run(&source).await;
    let old = rig.append(&target(&source, "numbers"), [1, 2]).await;
    rig.append(&target(&source, "numbers"), [3]).await;
    let rig = &rig;
    let ask = |version: String| async move {
        let statement = "SELECT count(*) FROM \"a.tlane:numbers\"".into();
        let query = Query { statement, parameters: Default::default() };
        rig.engine.sql(&caller(), &version, &query).await?.try_collect::<Vec<_>>().await
    };
    assert_eq!(crate::rig::ints(&ask("main".into()).await.unwrap()), [3]);
    assert_eq!(crate::rig::ints(&ask(old).await.unwrap()), [2]);
    let unknown = ask("0".repeat(64)).await;
    assert!(matches!(unknown, Err(Error::VersionGone(_))), "{unknown:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_result_without_rows_has_columns() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    rig.run(&source).await;
    for empty in ["SELECT x FROM \"a.tlane:numbers\"", "SELECT id AS x FROM jobs WHERE id = 'none'"] {
        let pages = rig.sql(empty).await;
        assert_eq!((pages.len(), pages[0].num_rows()), (1, 0), "{empty}");
        assert_eq!(pages[0].schema().field(0).name(), "x");
    }
    assert_eq!(rig.sql("SELECT 1").await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn system_tables_describe_the_store() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    let first = rig.run(&source).await;
    rig.append(&target(&source, "numbers"), [1, 2]).await;
    let second = rig.run(&source).await;
    let pin = rig.engine.pin(&caller(), "main", None).await.unwrap().0;

    assert_eq!(
        rig.texts("SELECT id FROM jobs ORDER BY submitted").await,
        [first.run_id, second.run_id.clone()]
    );
    let calls =
        format!("SELECT op FROM calls WHERE job = '{}' AND status = 'succeeded' ORDER BY op", second.run_id);
    assert_eq!(rig.texts(&calls).await, ["a.tlane:a", "a.tlane:b"]);
    assert_eq!(rig.ints("SELECT count(*) FROM errors").await, [0]);
    assert_eq!(rig.ints("SELECT count(*) FROM logs").await, [0]);
    assert_eq!(
        rig.texts("SELECT commit_id FROM refs WHERE kind = 'branch'").await,
        [second.commit.clone().unwrap()]
    );
    assert_eq!(rig.texts("SELECT id FROM pins").await, [pin]);
    assert_eq!(
        rig.texts("SELECT name FROM ops WHERE current ORDER BY name").await,
        ["ops.py:double", "ops.py:inc"]
    );
    let tables = "SELECT name FROM tables ORDER BY name";
    assert_eq!(rig.texts(tables).await, ["a.tlane:a", "a.tlane:b", "a.tlane:numbers", "a.tlane:wide"]);
    let a = target(&source, "a").node.0;
    let edges = format!("SELECT target FROM edges WHERE source = '{a}' AND slot = 'row'");
    assert_eq!(rig.texts(&edges).await, [target(&source, "b").node.0]);
    assert_eq!(rig.texts(&format!("SELECT state FROM nodes WHERE id = '{a}'")).await, ["stored"]);
    assert_eq!(rig.ints("SELECT count(*) FROM workers").await, [0]);
    let versions = rig.texts("SELECT commit_id FROM versions ORDER BY created_at").await;
    assert_eq!((versions.len(), versions.last()), (3, second.commit.as_ref()));
    assert_eq!(rig.texts("SELECT refs_backend FROM projects WHERE current").await, ["object"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_limited_token_reads_only_its_tables() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    rig.run(&source).await;
    let scope = Scope { tables: Some(["a.tlane:a".to_owned()].into()), ..(*Scope::everything()).clone() };
    let limited = Caller { scope: Arc::new(scope), ..caller() };
    let ask = |statement: &str| Query { statement: statement.into(), parameters: Default::default() };
    assert!(rig.engine.sql(&limited, "main", &ask("SELECT * FROM \"a.tlane:a\"")).await.is_ok());
    for hidden in ["SELECT * FROM \"a.tlane:b\"", "SELECT * FROM jobs"] {
        let refused = rig.engine.sql(&limited, "main", &ask(hidden)).await;
        assert!(matches!(refused.err(), Some(Error::PermissionDenied(_))), "{hidden}");
    }
    let scope = Scope {
        branches: Some(vec!["dev".to_owned()].into_iter().collect()),
        ..(*Scope::everything()).clone()
    };
    let elsewhere = Caller { scope: Arc::new(scope), ..caller() };
    for refused in [
        rig.engine.sql(&elsewhere, "main", &ask("SELECT 1")).await.err(),
        rig.engine
            .run(tl_engine::RunSubmission { caller: elsewhere, ..crate::rig::submission(None) }, &source)
            .await
            .err(),
    ] {
        assert!(matches!(refused, Some(Error::PermissionDenied(_))));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn pins_name_versions_tables_and_columns() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    let first = rig.run(&source).await;
    rig.append(&target(&source, "numbers"), [1]).await;
    let second = rig.run(&source).await;
    let pinned = "SELECT id FROM jobs WHERE pinned";
    assert_eq!(rig.texts(pinned).await, [""; 0]);
    for name in ["a.tlane:a", "a.tlane:wide.y", "a.tlane:numbers"] {
        rig.engine.pin(&caller(), "main", Some(name)).await.unwrap();
    }
    let commit = rig.engine.pin(&caller(), first.commit.as_ref().unwrap(), None).await.unwrap().0;
    let kinds = "SELECT kind || ' ' || coalesce(label, '') || ' ' || (lineage_hash IS NOT NULL)
        || ' ' || (snapshot_hash IS NOT NULL) AS pin FROM pins ORDER BY pin";
    assert_eq!(
        rig.texts(kinds).await,
        [
            "column a.tlane:wide.y true true",
            "commit  false true",
            "table a.tlane:a true true",
            "table a.tlane:numbers false true"
        ]
    );
    let mut both = [first.run_id, second.run_id.clone()];
    both.sort();
    assert_eq!(rig.texts(&format!("{pinned} ORDER BY id")).await, both);
    assert!(rig.engine.unpin(&caller(), &commit).await.unwrap());
    assert_eq!(rig.texts(pinned).await, [second.run_id]);
    for missing in ["a.tlane:none", "a.tlane:wide.none"] {
        let refused = rig.engine.pin(&caller(), "main", Some(missing)).await;
        assert!(matches!(refused, Err(Error::NotFound(_))), "{refused:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_branch_lists_its_own_failed_and_active_runs() {
    // Without a heartbeat, a request to stop stays one.
    let rig = Rig::with(|builder| builder.heartbeat(Duration::from_secs(600)));
    let source = compile(&rig.engine, SOURCE);
    rig.run(&source).await;
    rig.append(&target(&source, "numbers"), [1]).await;
    rig.calls.set("double", |_| Err(tl_core::Error::Call("no".into())));
    let failed = rig.run(&source).await.run_id;
    rig.calls.set("double", |x| Ok(vec![x * 2]));

    let mut started = rig.calls.hang("inc");
    let sha = "0123456789abcdef0123456789abcdef01234567";
    let run = RunSubmission {
        git: GitRun { git_sha: sha.into(), ..GitRun::default() },
        targets: vec![target(&source, "b")],
        detach: true,
        ..submission(None)
    };
    let active = rig.engine.run(run, &source).await.unwrap().run_id;
    soon(started.recv()).await.unwrap();
    crate::rig::appears(&rig, &RefKeys::run(&active)).await;
    let live = "SELECT status || ' ' || name || ' ' || git_sha FROM jobs WHERE finished IS NULL";
    let shown = |status: &str| format!("{status} a.tlane:b {sha}");
    assert_eq!(rig.texts(live).await, [shown("active")]);
    let targets = rig.texts("SELECT targets FROM jobs WHERE finished IS NULL").await;
    assert_eq!(targets, [serde_json::to_string(&[target(&source, "b")]).unwrap()]);

    let other = Rig::reopen(rig.dir.clone(), crate::worker::Calls::usual(), |builder| builder);
    assert!(other.engine.cancel(&caller(), &active).await.unwrap());
    assert_eq!(other.texts(live).await, [shown("cancelling")]);

    // Another branch shares the past, but not these two runs.
    let recent = format!("SELECT count(*) FROM jobs WHERE id IN ('{failed}', '{active}')");
    assert_eq!(rig.ints(&recent).await, [2]);
    let head = rig.head().await.unwrap();
    let query = Query { statement: recent, parameters: Default::default() };
    let pages = rig.engine.sql(&caller(), &head, &query).await.unwrap();
    assert_eq!(crate::rig::ints(&pages.try_collect::<Vec<_>>().await.unwrap()), [0]);
    rig.engine.cancel(&caller(), &active).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_of_an_old_commit_sees_it_and_always_tells_the_columns() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    let empty = rig.run(&source).await.commit.unwrap();
    let full = rig.append(&target(&source, "numbers"), [1, 2]).await;
    let ask = async |reference: &str| {
        let statement = "SELECT x FROM \"a.tlane:numbers\"".into();
        let query = Query { statement, parameters: Default::default() };
        let pages = rig.engine.sql(&caller(), reference, &query).await.unwrap();
        pages.try_collect::<Vec<_>>().await.unwrap()
    };
    for (reference, rows) in [(&*empty, 0), (&*full, 2), ("main", 2)] {
        let pages = ask(reference).await;
        assert_eq!(pages[0].schema().field(0).name(), "x");
        assert_eq!(pages.iter().map(|page| page.num_rows()).sum::<usize>(), rows, "{reference}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_trace_leads_from_a_row_to_the_ones_behind_it() {
    let rig = Rig::new();
    let source = compile(&rig.engine, &format!("{SOURCE}let many = count_to(numbers.x)\n"));
    rig.append(&target(&source, "numbers"), [2, 3]).await;
    rig.run(&source).await;
    let by = &caller();
    let trace = |table: &'static str, row, column| rig.engine.trace(by, "main", table, row, column);
    let steps = |found: &Snapshot| -> Vec<_> {
        let rows = found.lineage.as_ref().unwrap().iter();
        rows.map(|row| (row.table.clone(), row.position, row.emission)).collect()
    };
    let step = |table: &str, row, emission| (format!("a.tlane:{table}"), row, emission);
    let found = trace("a.tlane:b", 1, None).await.unwrap();
    assert_eq!(steps(&found), [step("a", 1, None), step("numbers", 1, None)]);
    let ids = rig.texts("SELECT _id FROM \"a.tlane:a\" ORDER BY _pos").await;
    assert_eq!(found.lineage.unwrap()[0].id, ids[1]);
    // The third row is the first one that the second call returned.
    assert_eq!(steps(&trace("a.tlane:many", 2, None).await.unwrap()), [step("numbers", 1, Some(0))]);
    let added = trace("a.tlane:wide", 0, Some("y")).await.unwrap();
    assert_eq!(
        (added.traced.as_ref().unwrap().name.as_str(), steps(&added)),
        ("y", vec![step("numbers", 0, None)])
    );
    for missing in [trace("a.tlane:b", 99, None).await, trace("a.tlane:none", 0, None).await] {
        assert!(matches!(missing, Err(Error::NotFound(_))), "{missing:?}");
    }

    let mut scope = (*Scope::everything()).clone();
    scope.tables = Some(["a.tlane:b".to_owned()].into());
    let limited = Caller { scope: Arc::new(scope), ..caller() };
    let blind = rig.engine.trace(&limited, "main", "a.tlane:b", 1, None).await.unwrap();
    assert_eq!(steps(&blind), []);
    let hidden = rig.engine.trace(&limited, "main", "a.tlane:a", 1, None).await;
    assert!(matches!(hidden, Err(Error::PermissionDenied(_))), "{hidden:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_inspection_reads_one_block_of_one_version() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    let rows = 70_000;
    let old = rig.append(&target(&source, "numbers"), 0..rows).await;
    let read = Inspection {
        commit: old.clone(),
        live: true,
        block: None,
        position: None,
        trace: false,
        trace_column: None,
    };
    let engine = &rig.engine;
    let ask = |read: Inspection| async move {
        let statement = "SELECT x FROM \"a.tlane:numbers\" ORDER BY _pos".into();
        let query = Query { statement, parameters: Default::default() };
        let (found, pages) = engine.inspect(&caller(), "main", &query, &read).await?;
        let values = crate::rig::ints(&pages.try_collect::<Vec<_>>().await?);
        Result::Ok((found.tables["a.tlane:numbers"].clone(), values))
    };
    let (whole, values) = ask(read.clone()).await.unwrap();
    assert_eq!((whole.rows, whole.blocks, values.len()), (70_000, 2, 70_000));
    for (block, position, expected) in
        [(Some(0), None, 0..65_536), (Some(1), None, 65_536..rows), (None, Some(65_540), 65_536..rows)]
    {
        let (info, values) = ask(Inspection { block, position, ..read.clone() }).await.unwrap();
        assert_eq!(info.block, u64::from(expected.start > 0));
        assert!(values.into_iter().eq(expected), "{block:?} {position:?}");
    }
    let outside = ask(Inspection { position: Some(70_000), ..read.clone() }).await;
    assert!(matches!(outside, Err(Error::NotFound(_))), "{outside:?}");
    rig.append(&target(&source, "numbers"), [1]).await;
    assert!(matches!(ask(read.clone()).await, Err(Error::PlanStale)));
    assert_eq!(ask(Inspection { live: false, ..read }).await.unwrap().0.rows, 70_000);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_trace_ends_where_a_table_has_other_values_by_now() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    let numbers = target(&source, "numbers");
    rig.append(&numbers, [2, 3]).await;
    rig.run(&source).await;
    let steps = async || {
        let found = rig.engine.trace(&caller(), "main", "a.tlane:a", 0, None).await.unwrap();
        found.lineage.unwrap().into_iter().map(|row| row.table).collect::<Vec<_>>()
    };
    assert_eq!(steps().await, ["a.tlane:numbers"]);
    // The row stays in its place with its ID, but `a` was computed from another value.
    let update = EditOp::UpsertId { rows: vec![0], batch: numbers_of([9]) };
    rig.engine.edit(&caller(), "main", &integers(&numbers), &[update]).await.unwrap();
    assert_eq!(steps().await, Vec::<String>::new());
    rig.run(&source).await;
    assert_eq!(steps().await, ["a.tlane:numbers"]);
}
