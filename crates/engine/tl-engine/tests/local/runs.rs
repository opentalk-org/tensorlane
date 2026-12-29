//! Cold and warm runs, edits, loops and dropped results.
use futures_util::TryStreamExt;
use tl_api::{Query, Trial};
use tl_core::Error;
use tl_engine::{Engine, RunOptions, RunSubmission, SecretGrant, resolve_target};
use tl_tables::Tables;
use tl_types::RunStatus;

use crate::rig::{OPS, Rig, caller, compile, compile_with, ints, submission, target};

const PIPELINE: &str = "let first = [1, 2, 3]
let a = double(first.value)
let b = inc(a.value)
let sum = sql`SELECT sum(value) AS s FROM ${b}`
";

#[tokio::test(flavor = "multi_thread")]
async fn a_second_run_reads_and_writes_nothing() {
    let rig = Rig::new();
    let source = compile(&rig.engine, PIPELINE);
    let plan = rig.engine.plan(&caller(), &source, "main", &[], None).await.unwrap();
    assert!(!plan.summary.stages.is_empty() && !plan.unit_keys.is_empty());
    let cold = rig.run(&source).await;
    assert_eq!(cold.status, RunStatus::Succeeded);
    assert!(cold.dispatched_units >= 3 && cold.payload_puts > 0);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:b\" ORDER BY _pos").await, [3, 5, 7]);
    assert_eq!(rig.ints("SELECT s FROM \"a.tlane:sum\"").await, [15]);
    assert_eq!(rig.head().await, cold.commit);

    let warm = rig.run(&source).await;
    assert_ne!(warm.run_id, cold.run_id);
    assert_eq!(warm.commit, cold.commit);
    assert_eq!((warm.dispatched_units, warm.payload_gets, warm.payload_puts), (0, 0, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_edit_reaches_everything_that_reads_it() {
    let rig = Rig::new();
    let source = compile(
        &rig.engine,
        "external numbers: { x: int }\nlet a = double(numbers.x)\nlet many = count_to(numbers.x)\nlet all = total(many.value group all)\n",
    );
    rig.run(&source).await;
    assert_eq!(rig.ints("SELECT count(*) FROM \"a.tlane:a\"").await, [0]);
    rig.append(&target(&source, "numbers"), [3, 1]).await;
    let second = rig.run(&source).await;
    assert_eq!(second.status, RunStatus::Succeeded);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [6, 2]);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:many\" ORDER BY _pos").await, [1, 2, 3, 1]);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:all\"").await, [7]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plan_leaves_the_store_as_it_is() {
    let rig = Rig::new();
    let source = compile(
        &rig.engine,
        "external numbers: { x: int }\nlet a = double(numbers.x)\nlet b = inc(a.value)\n",
    );
    let plan = async || rig.engine.plan(&caller(), &source, "main", &[], None).await.unwrap();
    // Nobody has seen the source yet.
    assert!(!plan().await.summary.stages.is_empty());
    assert_eq!(rig.keys().await, [""; 0]);
    rig.run(&source).await;
    let keys = rig.keys().await;
    assert!(plan().await.summary.stages.is_empty());
    assert_eq!(rig.keys().await, keys);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_without_a_declared_secret_fails_before_anything_starts() {
    let rig = Rig::new();
    let source = "from \"ops.py\" import signed\nexternal numbers: { x: int }\nlet token = secret(\"KEY\")\nlet a = signed(numbers.x, token)\n";
    let source =
        compile_with(&rig.engine, source, &format!("{OPS}def signed(x: int, key: str) -> int: return x\n"));
    let run = |names: &[&str]| {
        let grant = |name: &&str| ((*name).to_owned(), SecretGrant::new("hunter2".into(), "v1".into()));
        let secrets = names.iter().map(grant).collect();
        rig.engine.run(RunSubmission { secrets, ..submission(None) }, &source)
    };
    let missing = run(&["OTHER"]).await.unwrap_err();
    assert!(
        matches!(&missing, Error::NotFound(message) if message == "missing declared secret KEY"),
        "{missing:?}"
    );
    assert!(rig.keys().await.iter().all(|key| !key.starts_with("refs/")), "it left no trace");
    let grant = SecretGrant::new("hunter2".into(), "v1".into());
    assert!(!format!("{grant:?}").contains("hunter2"));
}

/// More rows than one block of a result holds, so later stages find other blocks than planned.
#[tokio::test(flavor = "multi_thread")]
async fn a_chain_over_several_blocks_becomes_ready() {
    for rows in [4096, 4097, 6144] {
        let rig = Rig::new();
        let source = "external numbers: { x: int }\nlet a = double(numbers.x)\nlet b = inc(a.value)\n";
        let source = compile(&rig.engine, source);
        rig.run(&source).await;
        rig.append(&target(&source, "numbers"), 0..rows).await;
        assert_eq!(rig.run(&source).await.status, RunStatus::Succeeded, "{rows}");
        let sums = rig.ints("SELECT CAST(sum(value) AS BIGINT) FROM \"a.tlane:b\"").await;
        assert_eq!(sums, [rows * (rows - 1) + rows]);
        assert_eq!(rig.run(&source).await.dispatched_units, 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_pairs_the_rows_of_a_filter_with_those_they_came_from() {
    for rows in [10, 6144] {
        let rig = Rig::new();
        // The closure behind `pair` sees its first argument, which comes from the longer table.
        let source = "from \"ops.py\" import pair
external numbers: { x: int }
let a = double(numbers.x)
let kept = sql`SELECT * FROM ${numbers} WHERE x % 3 = 1`
let both = pair(a.value, kept.x)
";
        let ops = format!("{OPS}def pair(x: int, y: int) -> int: return x\n");
        rig.calls.set("pair", |x| Ok(vec![x]));
        let source = compile_with(&rig.engine, source, &ops);
        rig.run(&source).await;
        rig.append(&target(&source, "numbers"), 0..rows).await;
        assert_eq!(rig.run(&source).await.status, RunStatus::Succeeded);
        let expected: Vec<_> = (0..rows).filter(|x| x % 3 == 1).map(|x| 2 * x).collect();
        assert_eq!(rig.ints("SELECT value FROM \"a.tlane:both\" ORDER BY _pos").await, expected);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn names_can_show_and_extend_tables_of_older_versions() {
    let rig = Rig::new();
    let base = "let numbers = [1, 2, 3]\nlet m = double(numbers.value)\n";
    let first = rig.run(&compile(&rig.engine, base)).await.commit.unwrap();
    let more = format!("{base}let old = m@\"{first}\"\nlet wide = old extend {{ c = inc(wide.value) }}\n");
    assert_eq!(rig.run(&compile(&rig.engine, &more)).await.status, RunStatus::Succeeded);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:old\" ORDER BY _pos").await, [2, 4, 6]);
    assert_eq!(rig.ints("SELECT value + c FROM \"a.tlane:wide\" ORDER BY _pos").await, [5, 9, 13]);

    // KEEP compares with a source that reads a version, and nothing of it has to run again.
    let changed = compile_with(&rig.engine, &more, &OPS.replace("x * 2", "x + x"));
    let kept = rig.submit(&changed, Some("KEEP a.tlane:m")).await.unwrap();
    assert_eq!((kept.status, kept.dispatched_units), (RunStatus::Succeeded, 0));

    // The older table leaves the branch with its last name.
    rig.run(&compile(&rig.engine, base)).await;
    assert!(rig.try_sql("SELECT value FROM \"a.tlane:old\"").await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_target_can_name_a_column() {
    let rig = Rig::new();
    let text = "let first = [1, 2]
let wide = first extend { y = double(first.value) z = inc(first.value) }
let other = inc(first.value)
";
    let source = compile(&rig.engine, text);
    let resolve = |item: &str| resolve_target(&source.names, item);
    let found = resolve("a.tlane:wide.y").unwrap();
    let column = source.names.tables["a.tlane:wide"].columns["y"].target();
    assert_eq!(found, [("a.tlane:wide.y".to_owned(), column.into())]);
    // A column that was there before belongs to its first table.
    assert_eq!(resolve("a.tlane:wide.value").unwrap()[0].1, target(&source, "first"));
    // Each table with all that is behind it.
    let file: Vec<_> = resolve("a.tlane").unwrap().into_iter().map(|(name, _)| name).collect();
    assert_eq!(file, ["first", "other", "wide", "wide", "wide"].map(|name| format!("a.tlane:{name}")));
    assert!(matches!(resolve("a.tlane:wide.none"), Err(Error::NotFound(_))));

    let targets = found.into_iter().map(|(_, target)| target).collect();
    let done = rig.engine.run(RunSubmission { targets, ..submission(None) }, &source).await.unwrap();
    assert_eq!(done.status, RunStatus::Succeeded);
    assert_eq!(rig.calls.take("double"), [1, 2]);
    assert_eq!(rig.calls.take("inc"), [0; 0], "nobody asked for the others");

    let commit = done.commit.unwrap();
    let old = format!("{text}let old = other@\"{commit}\"\nlet before = wide@\"{commit}\"\n");
    let source = compile(&rig.engine, &old);
    assert!(resolve_target(&source.names, "a.tlane:old").is_ok());
    assert!(resolve_target(&source.names, "a.tlane:before.y").is_ok());
    let error = resolve_target(&source.names, "a.tlane:old.value").unwrap_err();
    assert!(error.to_string().contains("older version"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_target_with_added_columns_computes_all_of_them() {
    // Whichever of the two names is the shorter one.
    for (base, lab) in [("base", "lab"), ("base", "lab_draws")] {
        for item in [format!("a.tlane:{lab}"), "a.tlane".into()] {
            let rig = Rig::new();
            let text = format!(
                "let {base} = [{{ x: 1 }}, {{ x: 2 }}]\nlet {lab} = {base} extend {{ extra = double({base}.x) }}\n"
            );
            let source = compile(&rig.engine, &text);
            let found = resolve_target(&source.names, &item).unwrap();
            let targets = found.into_iter().map(|(_, target)| target).collect();
            let done = rig.engine.run(RunSubmission { targets, ..submission(None) }, &source).await.unwrap();
            assert_eq!(done.status, RunStatus::Succeeded);
            assert_eq!(rig.calls.take("double"), [1, 2], "{item}");
            let pages = rig.sql(&format!("SELECT * FROM \"a.tlane:{lab}\" ORDER BY _pos")).await;
            let schema = pages[0].schema();
            let columns: Vec<_> = schema.fields().iter().map(|field| field.name().as_str()).collect();
            assert_eq!(columns, ["x", "extra"]);
            assert_eq!(rig.ints(&format!("SELECT x FROM \"a.tlane:{lab}\" ORDER BY _pos")).await, [1, 2]);
            assert_eq!(rig.ints(&format!("SELECT extra FROM \"a.tlane:{lab}\" ORDER BY _pos")).await, [2, 4]);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_target_does_not_compute_what_others_add_to_it() {
    let rig = Rig::new();
    let source =
        compile(&rig.engine, "let base = [1, 2]\nlet lab = base extend { extra = double(base.value) }\n");
    let targets = resolve_target(&source.names, "a.tlane:base").unwrap();
    let targets = targets.into_iter().map(|(_, target)| target).collect();
    let done = rig.engine.run(RunSubmission { targets, ..submission(None) }, &source).await.unwrap();
    assert_eq!(done.status, RunStatus::Succeeded);
    assert_eq!(rig.calls.take("double"), [0; 0]);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:base\" ORDER BY _pos").await, [1, 2]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_has_the_kept_columns_of_temporary_rows() {
    let rig = Rig::new();
    let text = "let base = [1, 2]\ntemp let live = inc(base.value)\n\
        temp let lab = live extend { store extra = double(live.value) temp gone = inc(live.value) }\n";
    let source = compile(&rig.engine, text);
    let found = resolve_target(&source.names, "a.tlane").unwrap();
    let named: Vec<_> = found.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(named, ["a.tlane:base", "a.tlane:lab.extra"]);
    let targets = found.into_iter().map(|(_, target)| target).collect();
    let done = rig.engine.run(RunSubmission { targets, ..submission(None) }, &source).await.unwrap();
    assert_eq!(done.status, RunStatus::Succeeded);
    assert_eq!(rig.calls.take("double"), [2, 3]);
    // The key of a column means that column, also when it comes twice, and never the temporary table around it.
    let extra = resolve_target(&source.names, "a.tlane:lab.extra").unwrap().remove(0).1;
    let targets = vec![extra.clone(), extra];
    let again = rig.engine.run(RunSubmission { targets, ..submission(None) }, &source).await.unwrap();
    assert_eq!((again.status, again.dispatched_units), (RunStatus::Succeeded, 0));
    // Without targets a run means the same.
    let whole = rig.run(&source).await;
    assert_eq!((whole.status, whole.dispatched_units), (RunStatus::Succeeded, 0));
    let fresh = Rig::new();
    assert_eq!(fresh.run(&compile(&fresh.engine, text)).await.status, RunStatus::Succeeded);
    assert_eq!(fresh.calls.take("double"), [2, 3]);
}

async fn on(rig: &Rig, branch: &str, statement: &str) -> Vec<i64> {
    let query = Query { statement: statement.into(), parameters: Default::default() };
    let pages = rig.engine.sql(&caller(), branch, &query).await.unwrap();
    ints(&pages.try_collect::<Vec<_>>().await.unwrap())
}

const DOUBLED: &str = "external numbers: { x: int }\nlet a = double(numbers.x)\n";
const VALUES: &str = "SELECT value FROM \"a.tlane:a\" ORDER BY _pos";

#[tokio::test(flavor = "multi_thread")]
async fn a_run_can_start_from_a_version_of_another_branch() {
    let rig = Rig::new();
    let source = compile(&rig.engine, DOUBLED);
    let numbers = target(&source, "numbers");
    rig.append(&numbers, [1, 2]).await;
    let first = rig.run(&source).await.commit.unwrap();
    rig.append(&numbers, [3]).await;
    let second = rig.run(&source).await.commit.unwrap();
    rig.calls.take("double");
    let copy = |from: &str, branch: &str| {
        let options = RunOptions { from: Some(from.into()), trial: None };
        rig.engine.run_with(RunSubmission { branch: branch.into(), ..submission(None) }, options, &source)
    };
    // A new branch continues the version, whose results it has already.
    let made = copy(&first, "exp/copy").await.unwrap();
    assert_eq!((made.status, rig.calls.take("double")), (RunStatus::Succeeded, vec![]));
    assert_eq!(on(&rig, "exp/copy", VALUES).await, [2, 4]);
    let log = rig.engine.log(&caller(), "exp/copy", 2).await.unwrap();
    assert_eq!((&log[0].commit, &log[1].commit), (made.commit.as_ref().unwrap(), &first));
    assert_eq!(rig.head().await, Some(second.clone()));
    // Its rows are not the ones that the results of `main` belong to.
    assert_eq!(copy("main", "exp/copy").await.unwrap_err(), Error::PlanStale);
    assert_eq!(on(&rig, "exp/copy", VALUES).await, [2, 4]);
    // A tie of the version that a branch has and the one it starts from is an ordinary run.
    let same = copy("exp/copy", "exp/copy").await.unwrap();
    assert_eq!((same.commit, same.dispatched_units), (made.commit, 0));
    let missing = copy("nowhere", "exp/copy").await;
    assert!(matches!(missing, Err(Error::NotFound(_))), "{missing:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn results_of_a_seed_join_what_an_existing_branch_has() {
    let rig = Rig::new();
    let both = "let one = [1]\nlet a = double(one.value)\nlet two = [2]\nlet b = inc(two.value)\n";
    let source = compile(&rig.engine, both);
    let run = |branch: &str, table: &str, from: Option<&str>| {
        let targets = vec![target(&source, table)];
        let options = RunOptions { from: from.map(str::to_owned), trial: None };
        rig.engine.run_with(
            RunSubmission { branch: branch.into(), targets, ..submission(None) },
            options,
            &source,
        )
    };
    run("main", "a", None).await.unwrap();
    let other = run("other", "b", None).await.unwrap().commit.unwrap();
    rig.calls.take("double");
    run("other", "a", Some("main")).await.unwrap();
    assert_eq!(on(&rig, "other", VALUES).await, [2]);
    assert_eq!(on(&rig, "other", "SELECT value FROM \"a.tlane:b\"").await, [3]);
    let log = rig.engine.log(&caller(), "other", 2).await.unwrap();
    assert_eq!((&log[1].commit, rig.calls.take("double")), (&other, vec![]));
    assert_eq!(on(&rig, "main", "SELECT count(*) FROM \"a.tlane:a\"").await, [1]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_try_runs_the_first_rows_on_a_branch_of_its_own() {
    let rig = Rig::new();
    let source = compile(&rig.engine, DOUBLED);
    let numbers = target(&source, "numbers");
    let tried = |rows: u64, into: Option<&str>, targets| {
        let trial = Trial { rows: rows.try_into().unwrap(), into: into.map(str::to_owned) };
        let options = RunOptions { from: None, trial: Some(trial) };
        rig.engine.run_with(RunSubmission { targets, ..submission(None) }, options, &source)
    };
    let a = || vec![target(&source, "a")];
    let early = tried(1, None, a()).await.unwrap_err();
    assert!(early.to_string().contains("no commit yet"), "{early}");
    rig.append(&numbers, [1, 2, 3]).await;
    let head = rig.run(&source).await.commit;
    rig.calls.take("double");
    rig.calls.set("double", |x| Ok(vec![x * 10]));
    for (rows, expected) in [(2, [10, 20, 6]), (1, [10, 4, 6])] {
        assert_eq!(tried(rows, None, a()).await.unwrap().status, RunStatus::Succeeded);
        assert_eq!(rig.calls.take("double").len() as u64, rows);
        assert_eq!(on(&rig, "try/main", VALUES).await, expected);
    }
    assert_eq!((rig.head().await, on(&rig, "main", VALUES).await), (head, vec![2, 4, 6]));
    // What is refused leaves the previous try.
    for (into, targets) in [(Some("main"), a()), (Some("exp/a"), a()), (None, vec![])] {
        assert!(tried(1, into, targets).await.is_err(), "{into:?}");
    }
    assert_eq!(on(&rig, "try/main", VALUES).await, [10, 4, 6]);
    tried(1, Some("try/mine"), a()).await.unwrap();
    assert_eq!(on(&rig, "try/mine", VALUES).await, [10, 4, 6]);

    // A try that fails or never starts leaves the previous one too.
    let before = rig.engine.stores().tables().resolve_head("try/main").await.unwrap().0;
    rig.calls.set("double", |_| Err(tl_core::runtime("no")));
    assert_eq!(tried(1, None, a()).await.unwrap().status, RunStatus::Failed);
    rig.calls.set("double", |x| Ok(vec![x * 100]));
    let bad = RunSubmission { targets: a(), ..submission(None) };
    let bad = RunSubmission { git: tl_run::GitRun { run_id: "../x".into(), ..bad.git.clone() }, ..bad };
    let trial = Trial { rows: 1.try_into().unwrap(), into: None };
    let options = RunOptions { from: None, trial: Some(trial) };
    assert!(rig.engine.run_with(bad, options, &source).await.is_err());
    assert_eq!(rig.engine.stores().tables().resolve_head("try/main").await.unwrap().0, before);
    assert_eq!(on(&rig, "try/main", VALUES).await, [10, 4, 6]);
    tried(1, None, a()).await.unwrap();
    assert_eq!(on(&rig, "try/main", VALUES).await, [100, 4, 6]);
    // It starts from the head of the branch, and not from the try that it replaces.
    let log = rig.engine.log(&caller(), "try/main", 2).await.unwrap();
    assert_eq!(Some(&log[1].commit), rig.head().await.as_ref());
    crate::access::protect(&rig, "try/main").await;
    assert!(matches!(tried(1, None, a()).await, Err(Error::PermissionDenied(_))));
}
