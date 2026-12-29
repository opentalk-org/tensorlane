//! Edits of some rows, which repeat only the calls that read them, and leave all others their identity.
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use tl_api::Volume;
use tl_core::{Error, Map};
use tl_engine::{EditSource, Engine};
use tl_graph::Compilation;
use tl_refs::RefKeys;
use tl_run::{Caller, Once};
use tl_tables::{EditOp, Tables, decode_cbor, encode_cbor};
use tl_types::RunStatus;

use crate::rig::{Rig, caller, compile, editable, integers, numbers, target};
use crate::worker::{Calls, has_python};

const BLOCK: i64 = 65_536;
const KEYED: &str = "external numbers: { key id: str, x: int }
let a = double(numbers.x)
let b = inc(a.value)
let next = sql`SELECT x + 100 AS y FROM ${numbers}`
let c = slow(next.y)
";

fn people(rows: impl IntoIterator<Item = (i64, i64)>) -> RecordBatch {
    let (ids, xs): (Vec<_>, Vec<_>) = rows.into_iter().map(|(id, x)| (format!("p{id}"), x)).unzip();
    let ids: ArrayRef = Arc::new(StringArray::from(ids));
    let xs: ArrayRef = Arc::new(Int64Array::from(xs));
    RecordBatch::try_from_iter([("id", ids), ("x", xs)]).unwrap()
}

async fn edit(rig: &Rig, source: &Compilation, op: EditOp) {
    rig.engine.edit(&caller(), "main", &editable(source, "numbers"), &[op]).await.unwrap();
}

/// Arguments that each function saw in a run.
async fn repeated(rig: &Rig, source: &Compilation) -> [Vec<i64>; 3] {
    let outcome = rig.run(source).await;
    assert_eq!(outcome.status, RunStatus::Succeeded);
    ["double", "inc", "slow"].map(|name| rig.calls.take(name))
}

async fn sum(rig: &Rig, table: &str) -> i64 {
    rig.ints(&format!("SELECT CAST(sum(value) AS BIGINT) FROM \"a.tlane:{table}\"")).await[0]
}

#[tokio::test(flavor = "multi_thread")]
async fn an_edit_repeats_only_the_calls_that_read_it() {
    let rig = Rig::new();
    let source = compile(&rig.engine, KEYED);
    rig.run(&source).await;
    // Two blocks.
    let rows = BLOCK + 1000;
    edit(&rig, &source, EditOp::Append(people((0..rows).map(|i| (i, i))))).await;
    assert_eq!(repeated(&rig, &source).await.map(|calls| calls.len() as i64), [rows; 3]);
    let total = rows * (rows - 1) / 2;
    assert_eq!((sum(&rig, "a").await, sum(&rig, "b").await), (2 * total, 2 * total + rows));

    let changed = people([(7, 1007), (BLOCK + 5, BLOCK + 2005)]);
    edit(&rig, &source, EditOp::Upsert { key_col: "id".into(), batch: changed }).await;
    let [double, inc, slow] = repeated(&rig, &source).await;
    assert_eq!(double, [1007, BLOCK + 2005]);
    assert_eq!(inc, [2014, 2 * BLOCK + 4010]);
    assert_eq!(slow, [1107, BLOCK + 2105]);
    let total = total + 3000;
    assert_eq!((sum(&rig, "b").await, sum(&rig, "c").await), (2 * total + rows, total + 100 * rows));

    let keys = vec!["p0".to_owned(), format!("p{BLOCK}")];
    edit(&rig, &source, EditOp::DeleteKeys { key_col: "id".into(), keys }).await;
    assert_eq!(repeated(&rig, &source).await, [const { Vec::<i64>::new() }; 3]);
    let (total, rows) = (total - BLOCK, rows - 2);
    assert_eq!((sum(&rig, "b").await, sum(&rig, "c").await), (2 * total + rows, total + 100 * rows));

    edit(&rig, &source, EditOp::Append(people([(-1, 5)]))).await;
    assert_eq!(repeated(&rig, &source).await, [vec![5], vec![10], vec![105]]);
    let wrong = "SELECT count(*) FROM \"a.tlane:numbers\" p JOIN \"a.tlane:b\" b ON p._pos = b._pos
        WHERE b.value <> 2 * p.x + 1";
    assert_eq!(rig.ints(wrong).await, [0]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plan_counts_only_the_new_rows_of_a_source_that_grew() {
    let rig = Rig::new();
    let source = compile(&rig.engine, "external numbers: { x: int }\nlet a = double(numbers.x)\n");
    rig.run(&source).await;
    rig.append(&target(&source, "numbers"), 0..BLOCK).await;
    rig.run(&source).await;
    rig.append(&target(&source, "numbers"), 0..5).await;
    let plan = rig.engine.plan(&caller(), &source, "main", &[], None).await.unwrap();
    let [stage] = plan.summary.stages.as_slice() else { panic!("{:?}", plan.summary.stages) };
    assert!(matches!(stage.volume, Volume::Exact { rows_upper_bound: 5, .. }), "{:?}", stage.volume);
    rig.calls.take("double");
    rig.run(&source).await;
    assert_eq!(rig.calls.take("double"), [0, 1, 2, 3, 4]);
}

#[tokio::test(flavor = "multi_thread")]
async fn rows_keep_their_id_and_origin_after_others_are_gone() {
    let rig = Rig::new();
    let source = compile(
        &rig.engine,
        &format!("{KEYED}let ids = sql`SELECT _id AS id, x FROM ${{numbers}}`\nlet used = inc(ids.x)\n"),
    );
    rig.run(&source).await;
    edit(&rig, &source, EditOp::Append(people((0..4).map(|i| (i, 10 * i))))).await;
    let first = rig.run(&source).await;
    let ids = |table: &str, order: &str| format!("SELECT _id FROM \"a.tlane:{table}\" ORDER BY {order}");
    let before = [rig.texts(&ids("numbers", "x")).await, rig.texts(&ids("a", "value")).await];
    let inside = "SELECT id FROM \"a.tlane:ids\" ORDER BY x";
    assert_eq!(rig.texts(inside).await, before[0]);

    edit(&rig, &source, EditOp::DeleteKeys { key_col: "id".into(), keys: vec!["p0".into()] }).await;
    rig.calls.take("double");
    let second = rig.run(&source).await;
    assert_eq!(second.status, RunStatus::Succeeded);
    assert_eq!(rig.calls.take("double"), [0; 0]);
    assert_eq!(rig.texts(&ids("numbers", "x")).await, before[0][1..]);
    assert_eq!(rig.texts(&ids("a", "value")).await, before[1][1..]);
    assert_eq!(rig.texts(inside).await, before[0][1..]);
    assert_eq!(rig.ints("SELECT _pos FROM \"a.tlane:numbers\" ORDER BY x").await, [0, 1, 2]);

    // An output row names the row of the input that it came from.
    let parents = "SELECT a.value FROM \"a.tlane:a\" a JOIN \"a.tlane:numbers\" p ON a._parent = p._id
        WHERE a.value = 2 * p.x ORDER BY 1";
    assert_eq!(rig.ints(parents).await, [20, 40, 60]);
    for table in ["a.tlane:a", "a.tlane:numbers"] {
        assert_eq!(rig.texts(&format!("SELECT DISTINCT _source FROM \"{table}\"")).await, [table]);
    }
    let jobs = rig.texts("SELECT DISTINCT _job FROM \"a.tlane:a\"").await;
    assert!(
        jobs.iter().all(|job| [&first.run_id, &second.run_id].contains(&job)) && !jobs.is_empty(),
        "{jobs:?}"
    );
}

/// A caller whose edit may be sent again.
fn repeatable(key: &str, body: &str) -> Caller {
    Caller { once: Some(Once::new("tester", key, "Edit", body.as_bytes())), ..caller() }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_edit_of_a_source_creates_its_table() {
    let rig = Rig::new();
    let source = compile(&rig.engine, KEYED);
    let numbers = editable(&source, "numbers");
    let append = |rows: &[i64]| [EditOp::Append(people(rows.iter().map(|i| (*i, *i))))];
    let elsewhere = editable(&compile(&rig.engine, &format!("{KEYED}let more = [1]\n")), "numbers");
    assert_eq!(elsewhere, numbers);
    // Two at once: one creates the table, and the other adds to it.
    let (one, two) = (append(&[1]), append(&[2]));
    let caller = caller();
    let both = tokio::join!(
        rig.engine.edit(&caller, "main", &numbers, &one),
        rig.engine.edit(&caller, "main", &numbers, &two)
    );
    assert_ne!(both.0.unwrap(), both.1.unwrap());
    let rows = "SELECT x FROM \"a.tlane:numbers\" ORDER BY x";
    assert_eq!(rig.ints(rows).await, [1, 2]);
    // An edit without rows leaves a table too.
    rig.engine.edit(&caller, "other", &numbers, &[]).await.unwrap();
    assert_eq!(rig.engine.tables(&caller, "other").await.unwrap()["a.tlane:numbers"], numbers.target);
    let outcome = rig.run(&source).await;
    assert_eq!((outcome.status, sum(&rig, "a").await), (RunStatus::Succeeded, 6));
    assert!(EditSource::find(&source.names, "a.tlane:a").is_err());
    assert!(EditSource::find(&source.names, "a.tlane:missing").is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repeated_edit_happens_once_on_every_replica_and_after_a_restart() {
    let rig = Rig::new();
    let source = compile(&rig.engine, "external numbers: { x: int }\nlet a = double(numbers.x)\n");
    rig.run(&source).await;
    let numbers_of = target(&source, "numbers");
    let append = [EditOp::Append(numbers([1]))];
    let send = async |rig: &Rig, caller: Caller| {
        rig.engine.edit(&caller, "main", &integers(&numbers_of), &append).await
    };
    let first = send(&rig, repeatable("k", "a")).await.unwrap();
    rig.append(&numbers_of, [2]).await;

    let other = Rig::reopen(rig.dir.clone(), Calls::usual(), |builder| builder);
    assert_eq!(send(&other, repeatable("k", "a")).await.as_ref(), Ok(&first));
    assert!(matches!(send(&other, repeatable("k", "b")).await, Err(Error::Definition(_))));
    // The answer got lost before its record was complete. The branch still has the commit.
    let (refs, once) = (rig.engine.stores().refs(), repeatable("k", "a").once.unwrap());
    let key = RefKeys::control(&format!("once/e-{}", once.id));
    let state = refs.get(&key).await.unwrap();
    let mut record: Map<String, serde_json::Value> = decode_cbor(state.body.as_ref().unwrap()).unwrap();
    record.insert("done".into(), serde_json::Value::Null);
    let body = encode_cbor(&record).unwrap();
    assert!(refs.cas(&key, state.token.as_ref(), Some(body.into())).await.unwrap());
    assert_eq!(send(&other, repeatable("k", "a")).await, Ok(first));

    let both = tokio::join!(send(&rig, repeatable("c", "")), send(&other, repeatable("c", "")));
    assert_eq!(both.0.unwrap(), both.1.unwrap(), "two replicas that get one request make one edit");
    assert_eq!(rig.ints("SELECT x FROM \"a.tlane:numbers\" ORDER BY x").await, [1, 1, 2]);
}

#[tokio::test(flavor = "multi_thread")]
async fn groups_and_windows_that_an_edit_leaves_alone_keep_their_results() {
    if !has_python() {
        return;
    }
    let rig = Rig::new();
    let source = "external numbers: { x: int }
let sums = tally(numbers.x group by numbers.x)
let parts = repeat(numbers.x group by numbers.x)
let pairs = tally(numbers.x, @batch=2)
";
    let source = compile(&rig.engine, source);
    let numbers = target(&source, "numbers");
    let read =
        async |table: &str| rig.ints(&format!("SELECT value FROM \"a.tlane:{table}\" ORDER BY _pos")).await;
    let tables = async || (read("sums").await, read("parts").await, read("pairs").await);
    rig.append(&numbers, [1, 2, 2]).await;
    rig.turn(100);
    assert_eq!(rig.run(&source).await.status, RunStatus::Succeeded);
    assert_eq!(tables().await, (vec![101, 104], vec![101, 102, 102], vec![103, 102]));
    rig.asked();

    // The group of 1 and the first window have the same rows as before.
    rig.append(&numbers, [2, 3]).await;
    rig.turn(200);
    assert_eq!(rig.run(&source).await.status, RunStatus::Succeeded);
    let edited = (vec![101, 206, 203], vec![101, 202, 202, 202, 203], vec![103, 204, 203]);
    assert_eq!(tables().await, edited);
    assert_eq!(rig.asked(), [3, 3, 3, 4, 6, 6]);

    // What stays of a refreshed result is still the work of the REFRESH.
    let every =
        |verb: &str| ["sums", "parts", "pairs"].map(|name| format!("{verb} a.tlane:{name}")).join("; ");
    rig.turn(300);
    rig.submit(&source, Some(&every("REFRESH"))).await.unwrap();
    rig.append(&numbers, [3]).await;
    rig.turn(400);
    rig.run(&source).await;
    let mixed = (vec![301, 306, 406], vec![301, 302, 302, 302, 403, 403], vec![303, 304, 406]);
    assert_eq!(tables().await, mixed);
    rig.asked();
    rig.turn(500);
    let undo = rig.submit(&source, Some(&every("UNREFRESH"))).await.unwrap();
    assert_eq!(undo.status, RunStatus::Succeeded);
    let undone = (vec![501, 506, 506], vec![501, 502, 502, 502, 503, 503], vec![503, 504, 506]);
    assert_eq!(tables().await, undone);
    assert_eq!(rig.asked(), [1, 1, 3, 4, 6, 6, 6, 6, 6]);
    assert_eq!(rig.run(&source).await.dispatched_units, 0);
}

/// The rows from before the REFRESH belong to the inputs of that time.
#[tokio::test(flavor = "multi_thread")]
async fn an_undo_after_an_edit_brings_no_group_of_the_old_rows_back() {
    if !has_python() {
        return;
    }
    let rig = Rig::new();
    let source = "external numbers: { x: int }\nlet sums = tally(numbers.x group by numbers.x)\n";
    let source = compile(&rig.engine, source);
    let numbers = target(&source, "numbers");
    let sums = "SELECT value FROM \"a.tlane:sums\" ORDER BY _pos";
    rig.append(&numbers, [1, 2, 2]).await;
    rig.turn(100);
    rig.run(&source).await;
    rig.turn(200);
    rig.submit(&source, Some("REFRESH a.tlane:sums")).await.unwrap();
    rig.append(&numbers, [3]).await;
    rig.turn(300);
    rig.run(&source).await;
    assert_eq!(rig.ints(sums).await, [201, 204, 303]);
    // It only remembers that there was a REFRESH, without holding any rows from before it.
    let stores = rig.engine.stores().tables();
    let commit = stores.read_commit(0, &rig.head().await.unwrap()).await.unwrap().unwrap();
    let meta = stores.commit_meta(&commit).await.unwrap().unwrap();
    let before = meta.nodes[&target(&source, "sums").node].original.clone().unwrap();
    assert!(before.tables.is_empty() && before.counts.is_empty(), "{before:?}");
    rig.turn(400);
    let undo = rig.submit(&source, Some("UNREFRESH a.tlane:sums")).await.unwrap();
    assert_eq!(undo.status, RunStatus::Succeeded);
    assert_eq!(rig.ints(sums).await, [401, 404, 403]);
    assert_eq!(rig.run(&source).await.dispatched_units, 0);
}

/// An edit that takes back the one before makes the inputs of an outdated REFRESH current again.
#[tokio::test(flavor = "multi_thread")]
async fn an_undo_never_needs_groups_that_an_edit_let_go() {
    if !has_python() {
        return;
    }
    let rig = Rig::new();
    let source = "external numbers: { x: int }\nlet sums = tally(numbers.x group by numbers.x)\n";
    let source = compile(&rig.engine, source);
    let numbers = target(&source, "numbers");
    let sums = "SELECT value FROM \"a.tlane:sums\" ORDER BY _pos";
    rig.append(&numbers, [1, 2, 2]).await;
    rig.turn(100);
    rig.run(&source).await;
    rig.turn(200);
    rig.submit(&source, Some("REFRESH a.tlane:sums")).await.unwrap();
    rig.append(&numbers, [3]).await;
    rig.run(&source).await;
    let gone = EditOp::DeleteId { rows: vec![3] };
    rig.engine.edit(&caller(), "main", &integers(&numbers), &[gone]).await.unwrap();
    rig.run(&source).await;
    assert_eq!(rig.ints(sums).await, [201, 204]);
    rig.turn(300);
    let undo = rig.submit(&source, Some("UNREFRESH a.tlane:sums")).await.unwrap();
    assert_eq!(undo.status, RunStatus::Succeeded);
    assert_eq!(rig.ints(sums).await, [301, 304]);
}

/// What an edit left of the rows from before a REFRESH does not get in the way of the next one.
#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_after_an_edit_of_a_refreshed_table_succeeds() {
    if !has_python() {
        return;
    }
    let rig = Rig::new();
    let source = "external numbers: { x: int }\nlet sums = tally(numbers.x group by numbers.x)\n";
    let source = compile(&rig.engine, source);
    let sums = "SELECT value FROM \"a.tlane:sums\" ORDER BY _pos";
    rig.append(&target(&source, "numbers"), [1, 2, 2]).await;
    rig.turn(100);
    rig.run(&source).await;
    rig.turn(200);
    rig.submit(&source, Some("REFRESH a.tlane:sums")).await.unwrap();
    rig.append(&target(&source, "numbers"), [3]).await;
    rig.turn(300);
    rig.run(&source).await;
    assert_eq!(rig.ints(sums).await, [201, 204, 303]);
    for (turn, verb) in [(400, "REFRESH"), (500, "REFRESH"), (600, "UNREFRESH")] {
        rig.turn(turn);
        let done = rig.submit(&source, Some(&format!("{verb} a.tlane:sums"))).await.unwrap();
        assert_eq!(done.status, RunStatus::Succeeded, "{verb}");
        assert_eq!(rig.ints(sums).await, [turn + 1, turn + 4, turn + 3]);
        assert_eq!(rig.run(&source).await.dispatched_units, 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn groups_are_not_compared_across_a_change_of_columns() {
    if !has_python() {
        return;
    }
    let rig = Rig::new();
    let text = |columns: &str| {
        format!(
            "external numbers: {{ x: int }}\nlet picked = sql`SELECT {columns} FROM ${{numbers}}`\n\
             let sums = tally(picked.x group by picked.x)\n"
        )
    };
    let source = compile(&rig.engine, &text("x"));
    rig.append(&target(&source, "numbers"), [1, 2]).await;
    rig.turn(100);
    assert_eq!(rig.run(&source).await.status, RunStatus::Succeeded);
    // The column `x` has another number now.
    let wider = compile(&rig.engine, &text("x + 50 AS note, x"));
    rig.append(&target(&wider, "numbers"), [2]).await;
    let done = rig.run(&wider).await;
    assert_eq!(done.status, RunStatus::Succeeded, "{:?}", rig.texts("SELECT message FROM errors").await);
    let sums = rig.ints("SELECT value % 100 FROM \"a.tlane:sums\" ORDER BY _pos").await;
    assert_eq!(sums, [1, 4]);
}

#[tokio::test(flavor = "multi_thread")]
async fn row_ids_of_a_query_select_the_rows_of_an_edit() {
    let rig = Rig::new();
    let source = compile(&rig.engine, KEYED);
    let numbers = editable(&source, "numbers");
    edit(&rig, &source, EditOp::Append(people([(0, 0), (1, 1), (2, 2)]))).await;
    let query = "SELECT _id FROM \"a.tlane:numbers\" ORDER BY _pos";
    let before = rig.texts(query).await;
    let rows = numbers.row_numbers(&before[1..]).unwrap();
    edit(&rig, &source, EditOp::DeleteId { rows: rows[..1].to_vec() }).await;
    edit(&rig, &source, EditOp::UpsertId { rows: rows[1..].to_vec(), batch: people([(2, 20)]) }).await;
    assert_eq!(rig.ints("SELECT x FROM \"a.tlane:numbers\" ORDER BY _pos").await, [0, 20]);
    assert_eq!(rig.texts(query).await, [before[0].clone(), before[2].clone()]);
    for wrong in ["", "0", &"g".repeat(32), &before[0].to_uppercase(), &"0".repeat(32)] {
        assert!(numbers.row_numbers(&[wrong.to_owned()]).is_err(), "{wrong}");
    }
}
