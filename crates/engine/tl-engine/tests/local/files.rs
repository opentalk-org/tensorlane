//! Files outside the store as inputs, and what happens when they change.
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use arrow_array::builder::{BinaryBuilder, FixedSizeBinaryBuilder, ListBuilder};
use arrow_array::{ArrayRef, BinaryArray, Int32Array, Int64Array, RecordBatch, StringArray};
use bytes::Bytes;
use futures_util::TryStreamExt;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use tl_columns::StoredFile;
use tl_core::Error;
use tl_engine::{EditOp, Engine, with_files};
use tl_refs::RefKeys;
use tl_run::{Caller, Eviction, GcPolicy, Scope};
use tl_types::{GcMode, RunStatus};

use crate::rig::{Rig, caller, compile, editable};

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

/// Bytes of a stored file, as a caller sees `main`.
async fn file(rig: &Rig, by: &Caller, name: &[u8; 52], range: Option<Range<u64>>) -> Result<Vec<u8>, Error> {
    let chunks = rig.engine.read_blob(by, "main", name, range).await?;
    Ok(chunks.try_collect::<Vec<_>>().await?.concat())
}

/// An append of one row for each file. A stored one has a descriptor.
fn append(files: &[Result<[u8; 52], &[u8]>]) -> Vec<EditOp> {
    let field = |row: usize, file: &Result<_, _>| {
        file.as_ref().ok().map(|d| StoredFile { field: "file".into(), row, descriptor: *d })
    };
    let stored: Vec<_> = files.iter().enumerate().filter_map(|(row, file)| field(row, file)).collect();
    let xs: ArrayRef = Arc::new(Int64Array::from_iter_values(0..files.len() as i64));
    let inline: ArrayRef = Arc::new(BinaryArray::from_iter(files.iter().map(|file| file.err())));
    let batch = RecordBatch::try_from_iter([("x", xs), ("file", inline)]).unwrap();
    with_files(&batch, &stored).unwrap().into_iter().map(EditOp::Append).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn rows_refer_to_files_that_are_stored_and_to_no_others() {
    let rig = Rig::new();
    let source = compile(
        &rig.engine,
        "external numbers: { x: int, file: blob? }\nexternal other: { x: int, file: blob? }\n",
    );
    let (numbers, other) = (editable(&source, "numbers"), editable(&source, "other"));
    let limited = |allow: &str| {
        let mut scope = (*Scope::everything()).clone();
        scope.tables = Some([allow.to_owned()].into());
        Caller { scope: Arc::new(scope), ..caller() }
    };
    let data: Vec<u8> = (0..200_000_u32).map(|i| (i % 251) as u8).collect();
    let by = &caller();
    let put = |data: Vec<u8>| rig.engine.put_blob(by, data.into(), 60);
    let (large, small) = (put(data.clone()).await.unwrap(), put(b"small".to_vec()).await.unwrap());
    assert!(rig.engine.put_blob(&caller(), Bytes::from_static(b"x"), 0).await.is_err());
    // Nobody finds an upload before a row has it.
    assert!(matches!(
        file(&rig, &caller(), &large, None).await,
        Err(Error::VersionGone(_) | Error::NotFound(_))
    ));

    let mut forged = large;
    forged[0] ^= 1;
    let mut longer = large;
    longer[51] ^= 1;
    for wrong in [forged, longer] {
        let refused = rig.engine.edit(&caller(), "main", &numbers, &append(&[Ok(wrong)])).await;
        assert!(matches!(refused, Err(Error::NotFound(_))), "{refused:?}");
    }
    let rows = append(&[Ok(large), Err(b"inline"), Ok(small), Ok(large)]);
    rig.engine.edit(&caller(), "main", &numbers, &rows).await.unwrap();
    assert_eq!(rig.ints("SELECT x FROM \"a.tlane:numbers\" ORDER BY _pos").await, [0, 1, 2, 3]);
    assert_eq!(rig.ints("SELECT count(file) FROM \"a.tlane:numbers\"").await, [4]);
    assert!(file(&rig, &caller(), &large, None).await.unwrap() == data);
    assert_eq!(file(&rig, &caller(), &large, Some(100_000..100_010)).await.unwrap(), data[100_000..100_010]);
    assert_eq!(file(&rig, &caller(), &small, None).await.unwrap(), b"small");
    assert!(file(&rig, &caller(), &small, Some(2..9)).await.is_err());
    // A name alone gives nobody a file of a table that they may not read.
    let blind = limited("a.tlane:other");
    assert!(matches!(file(&rig, &blind, &large, None).await, Err(Error::NotFound(_))));

    let policy = GcPolicy { eviction: Eviction::Ttl { seconds: 0 }, ..GcPolicy::default() };
    rig.engine.gc(&caller(), GcMode::Full, false, &policy).await.unwrap();
    assert!(file(&rig, &caller(), &large, None).await.unwrap() == data);
    // Another table takes the file from the first one.
    rig.engine.edit(&caller(), "main", &other, &append(&[Ok(large)])).await.unwrap();
    assert!(file(&rig, &blind, &large, None).await.unwrap() == data);
}

const FILES: &str = "external numbers: { x: int, file: blob? }\n";

#[tokio::test(flavor = "multi_thread")]
async fn a_deleted_row_takes_its_file_along() {
    let rig = Rig::new();
    let source = compile(&rig.engine, FILES);
    let numbers = editable(&source, "numbers");
    let by = &caller();
    let mut names = Vec::new();
    for i in 0..2u8 {
        let data = vec![i; (5 << 20) + usize::from(i)];
        names.push(rig.engine.put_blob(by, data.into(), 60).await.unwrap());
    }
    rig.engine.edit(by, "main", &numbers, &append(&[Ok(names[0]), Ok(names[1])])).await.unwrap();
    assert!(file(&rig, by, &names[0], Some(0..1)).await.is_ok());
    let gone = EditOp::DeleteId { rows: vec![0] };
    rig.engine.edit(by, "main", &numbers, &[gone]).await.unwrap();
    assert!(matches!(file(&rig, by, &names[0], None).await, Err(Error::NotFound(_))));
    assert_eq!(file(&rig, by, &names[1], Some(0..1)).await.unwrap(), [1]);

    // Once history lets go of the row, collection has the file.
    let blobs = rig.dir.path().join("store/blobs");
    let old = SystemTime::now() - Duration::from_secs(2 * 86_400);
    let count = || crate::sharing::stored(&blobs).len();
    assert_eq!(count(), 2);
    for path in crate::sharing::stored(&rig.dir.path().join("store")) {
        std::fs::File::options().write(true).open(path).unwrap().set_modified(old).unwrap();
    }
    // The uploads stopped waiting for their rows long ago.
    let refs = rig.engine.stores().refs();
    for name in &names {
        let hash: String = name[..32].iter().map(|byte| format!("{byte:02x}")).collect();
        let key = RefKeys::pending_blob(&hash);
        let token = refs.get(&key).await.unwrap().token;
        assert!(refs.cas(&key, token.as_ref(), None).await.unwrap());
    }
    let policy = GcPolicy { eviction: Eviction::Ttl { seconds: 0 }, ..GcPolicy::default() };
    rig.engine.gc(by, GcMode::Full, false, &policy).await.unwrap();
    assert_eq!(count(), 1);
    assert_eq!(file(&rig, by, &names[1], Some(0..1)).await.unwrap(), [1]);
}

#[test]
fn files_start_pages_only_where_their_layout_changes() {
    let xs: ArrayRef = Arc::new(Int64Array::from_iter_values(0..6));
    let none: ArrayRef = Arc::new(BinaryArray::new_null(6));
    let batch = RecordBatch::try_from_iter([("x", xs), ("a", none.clone()), ("b", none)]).unwrap();
    let cell = |field: &str, row| StoredFile { field: field.into(), row, descriptor: [row as u8; 52] };
    let sizes = |files: &[StoredFile]| {
        let pages = with_files(&batch, files).unwrap();
        pages.iter().map(RecordBatch::num_rows).collect::<Vec<_>>()
    };
    assert_eq!(with_files(&batch, &[]).unwrap(), std::slice::from_ref(&batch));
    assert_eq!(sizes(&[cell("a", 1), cell("a", 2), cell("b", 3), cell("a", 5)]), [1, 2, 1, 1, 1]);
    assert_eq!(sizes(&[cell("a", 0), cell("b", 0), cell("b", 1)]), [1, 1, 4]);
    let twice = with_files(&batch, &[cell("a", 1), cell("a", 1)]).unwrap_err();
    assert!(twice.to_string().contains("two files for a of row 1"), "{twice}");
    assert!(with_files(&batch, &[cell("a", 6)]).is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_selects_files_however_they_are_stored() {
    let large = vec![7u8; 100_000];
    // Inline, none at all, stored, and all of them.
    let cases: [&[Option<&[u8]>]; 4] =
        [&[Some(b"a"), None], &[None], &[Some(&large), None], &[Some(b"a"), None, Some(&large)]];
    for case in cases {
        let rig = Rig::new();
        let source = compile(&rig.engine, FILES);
        let numbers = editable(&source, "numbers");
        for (x, value) in case.iter().enumerate() {
            let op = match value {
                Some(value) if value.len() > 1 => {
                    let name = rig.engine.put_blob(&caller(), value.to_vec().into(), 60).await.unwrap();
                    append(&[Ok(name)])
                }
                value => {
                    let xs: ArrayRef = Arc::new(Int64Array::from_iter_values([x as i64]));
                    let inline: ArrayRef = Arc::new(BinaryArray::from_iter([*value]));
                    vec![EditOp::Append(RecordBatch::try_from_iter([("x", xs), ("file", inline)]).unwrap())]
                }
            };
            rig.engine.edit(&caller(), "main", &numbers, &op).await.unwrap();
        }
        let pages = rig.sql("SELECT file FROM \"a.tlane:numbers\" ORDER BY _pos").await;
        assert_eq!(pages.iter().map(RecordBatch::num_rows).sum::<usize>(), case.len());
        let nulls = pages.iter().map(|page| page.column(0).logical_null_count()).sum::<usize>();
        assert_eq!(nulls, case.iter().filter(|value| value.is_none()).count());
        let whole = rig.sql("SELECT * FROM \"a.tlane:numbers\"").await;
        assert_eq!(whole.iter().map(RecordBatch::num_rows).sum::<usize>(), case.len());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_selects_lists_of_files_however_they_are_stored() {
    let rig = Rig::new();
    let source = compile(&rig.engine, "external numbers: { x: int, files: list[blob] }\n");
    let numbers = editable(&source, "numbers");
    let name = rig.engine.put_blob(&caller(), vec![7; 100_000].into(), 60).await.unwrap();
    let mut stored = ListBuilder::new(FixedSizeBinaryBuilder::new(52));
    stored.values().append_value(name).unwrap();
    stored.append(true);
    let mut inline = ListBuilder::new(BinaryBuilder::new());
    inline.values().append_value(b"a");
    inline.append(true);
    let lists: [ArrayRef; 2] = [Arc::new(stored.finish()), Arc::new(inline.finish())];
    for (x, list) in lists.into_iter().enumerate() {
        let xs: ArrayRef = Arc::new(Int64Array::from_iter_values([x as i64]));
        let row = RecordBatch::try_from_iter([("x", xs), ("files", list)]).unwrap();
        rig.engine.edit(&caller(), "main", &numbers, &[EditOp::Append(row)]).await.unwrap();
        for query in
            ["SELECT files FROM \"a.tlane:numbers\" ORDER BY _pos", "SELECT * FROM \"a.tlane:numbers\""]
        {
            let pages = rig.sql(query).await;
            assert_eq!(pages.iter().map(RecordBatch::num_rows).sum::<usize>(), x + 1, "{query}");
        }
    }
}
