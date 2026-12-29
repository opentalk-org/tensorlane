//! Cold and warm runs, edits, loops and dropped results.
use tl_core::Error;
use tl_engine::{Engine, RunSubmission, SecretGrant};
use tl_types::RunStatus;

use crate::rig::{OPS, Rig, caller, compile, compile_with, submission, target};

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
