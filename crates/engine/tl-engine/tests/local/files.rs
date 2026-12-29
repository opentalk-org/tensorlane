//! Files outside the store as inputs, and what happens when they change.
use std::path::Path;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use tl_core::Error;
use tl_types::RunStatus;

use crate::rig::{Rig, compile};

const FILE: &str = "project/data/orders.jsonl";
const SOURCE: &str = "type Order {
  x: int
  note: str?
}
let orders: Order = jsonl(\"data/orders.jsonl\")
let twice = double(orders.x)
";

fn write(rig: &Rig, lines: &str) {
    let file = rig.dir.path().join(FILE);
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(file, lines).unwrap();
}

async fn doubled(rig: &Rig) -> Vec<i64> {
    rig.ints("SELECT value FROM \"a.tlane:twice\" ORDER BY _pos").await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_is_read_again_only_after_it_changed() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    let missing = rig.submit(&source, None).await;
    assert!(matches!(missing, Err(Error::NotFound(_))), "{missing:?}");

    write(&rig, "{\"x\": 1, \"note\": \"first\"}\n{\"x\": 2}\n");
    let first = rig.run(&source).await;
    let errors = rig.texts("SELECT message FROM errors").await;
    assert_eq!((first.status, errors), (RunStatus::Succeeded, vec![]));
    assert_eq!(doubled(&rig).await, [2, 4]);
    assert_eq!(rig.ints("SELECT x FROM \"a.tlane:orders\" WHERE note IS NULL").await, [2]);

    let warm = rig.run(&source).await;
    assert_eq!((warm.commit, warm.dispatched_units), (first.commit, 0));
    assert_eq!((warm.payload_gets, warm.payload_puts), (0, 0));

    write(&rig, "{\"x\": 5}\n{\"x\": 2}\n{\"x\": 7}\n");
    let second = rig.run(&source).await;
    assert_eq!(second.status, RunStatus::Succeeded);
    assert_eq!(doubled(&rig).await, [10, 4, 14]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_file_arrives_whole_and_in_order() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    let note = "n".repeat(100);
    let lines: Vec<_> = (0..60_000).map(|x| format!("{{\"x\": {x}, \"note\": \"{note}\"}}")).collect();
    // The last line needs no end.
    write(&rig, &lines.join("\n"));
    assert_eq!(rig.run(&source).await.status, RunStatus::Succeeded);
    let wrong = "SELECT count(*) FROM \"a.tlane:orders\" WHERE x <> _pos OR length(note) <> 100";
    assert_eq!(rig.ints(wrong).await, [0]);
    assert_eq!(rig.ints("SELECT count(*) FROM \"a.tlane:twice\"").await, [60_000]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_does_not_publish_what_it_read_from_an_older_file() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    write(&rig, "{\"x\": 1}\n");
    let first = rig.run(&source).await;

    write(&rig, "{\"x\": 2}\n");
    let file = rig.dir.path().join(FILE);
    rig.calls.set("double", move |x| {
        std::fs::write(&file, "{\"x\": 3}\n").unwrap();
        Ok(vec![x * 2])
    });
    let stale = rig.submit(&source, None).await;
    assert!(matches!(stale, Err(Error::PlanStale)), "{stale:?}");
    assert_eq!(rig.head().await, first.commit);
    assert_eq!(doubled(&rig).await, [2]);
    assert_eq!(rig.run(&source).await.status, RunStatus::Succeeded);
    assert_eq!(doubled(&rig).await, [6]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_nobody_allowed_or_can_read_stops_the_plan() {
    let rig = Rig::new();
    let read = |file: &str| {
        compile(&rig.engine, &format!("let orders: int = {file}\nlet a = double(orders.value)\n"))
    };
    let outside = rig.submit(&read("jsonl(\"file:///etc/hosts\")"), None).await;
    assert!(matches!(outside, Err(Error::PermissionDenied(_))), "{outside:?}");
    let missing = rig.submit(&read("parquet(\"data/orders.parquet\")"), None).await;
    assert!(matches!(missing, Err(Error::NotFound(_))), "{missing:?}");
}

const PARQUET: &str = "project/data/orders.parquet";

/// A file with a row group for every two orders, and a column that the pipeline does not declare.
fn write_parquet(file: &Path, xs: &[i32], notes: &[Option<&str>]) {
    let columns: [(&str, ArrayRef, bool); 3] = [
        ("unread", Arc::new(Int32Array::from_iter_values(xs.iter().map(|x| -x))), false),
        ("note", Arc::new(StringArray::from(notes.to_vec())), true),
        ("x", Arc::new(Int32Array::from(xs.to_vec())), false),
    ];
    let batch = RecordBatch::try_from_iter_with_nullable(columns).unwrap();
    let properties = WriterProperties::builder().set_max_row_group_row_count(Some(2)).build();
    let mut data = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut data, batch.schema(), Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(file, data).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parquet_file_is_read_again_only_after_it_changed() {
    let rig = Rig::new();
    let source = compile(&rig.engine, &SOURCE.replace("jsonl", "parquet"));
    let file = rig.dir.path().join(PARQUET);
    write_parquet(&file, &[1, 2, 3], &[Some("first"), None, Some("third")]);
    let first = rig.run(&source).await;
    let errors = rig.texts("SELECT message FROM errors").await;
    assert_eq!((first.status, errors), (RunStatus::Succeeded, vec![]));
    assert_eq!(doubled(&rig).await, [2, 4, 6]);
    assert_eq!(rig.ints("SELECT x FROM \"a.tlane:orders\" ORDER BY _pos").await, [1, 2, 3]);
    let notes = "SELECT note FROM \"a.tlane:orders\" WHERE note IS NOT NULL ORDER BY _pos";
    assert_eq!(rig.texts(notes).await, ["first", "third"]);
    assert_eq!(rig.calls.take("double"), [1, 2, 3]);

    let warm = rig.run(&source).await;
    assert_eq!((warm.commit, warm.dispatched_units), (first.commit.clone(), 0));
    assert_eq!((warm.payload_gets, warm.payload_puts), (0, 0));
    assert!(rig.calls.take("double").is_empty());

    write_parquet(&file, &[5, 2], &[None, None]);
    let second = rig.run(&source).await;
    assert_eq!(second.status, RunStatus::Succeeded);
    assert_ne!(second.commit, first.commit);
    assert_eq!(doubled(&rig).await, [10, 4]);

    // The file changes once more while a run reads its second version.
    write_parquet(&file, &[7], &[None]);
    let changed = file.clone();
    rig.calls.set("double", move |x| {
        write_parquet(&changed, &[8], &[None]);
        Ok(vec![x * 2])
    });
    let stale = rig.submit(&source, None).await;
    assert!(matches!(stale, Err(Error::PlanStale)), "{stale:?}");
    assert_eq!(rig.head().await, second.commit);
    assert_eq!(doubled(&rig).await, [10, 4]);
    assert_eq!(rig.run(&source).await.status, RunStatus::Succeeded);
    assert_eq!(doubled(&rig).await, [16]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parquet_file_with_other_types_fails_the_run() {
    let rig = Rig::new();
    let types = "type Order { x: str }\nlet orders: Order = parquet(\"data/orders.parquet\")\n";
    let source = compile(&rig.engine, types);
    write_parquet(&rig.dir.path().join(PARQUET), &[1], &[None]);
    let failed = rig.submit(&source, None).await;
    let text = format!("{failed:?} {:?}", rig.texts("SELECT message FROM errors").await);
    assert!(!matches!(&failed, Ok(run) if run.status == RunStatus::Succeeded), "{text}");
    assert_eq!(rig.head().await, None);
    assert!(text.contains("column x: str") && text.contains("Int32"), "{text}");
}
