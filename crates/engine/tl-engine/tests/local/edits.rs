//! Edits of some rows, which repeat only the calls that read them, and leave all others their identity.
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use tl_api::Volume;
use tl_core::{Error, Map};
use tl_engine::{EditSource, Engine};
use tl_graph::Compilation;
use tl_refs::RefKeys;
use tl_run::{Caller, Once};
use tl_tables::{EditOp, decode_cbor, encode_cbor};
use tl_types::RunStatus;

use crate::rig::{Rig, caller, compile, editable, integers, numbers, target};
use crate::worker::Calls;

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
