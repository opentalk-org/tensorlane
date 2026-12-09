use super::*;
use crate::catalog::Catalog;
use crate::leases::tests::coordinator;
use arrow_array::{ArrayRef, Int64Array, StringArray};
use fg_link::{Carrier, Faults, pair};
use fg_model::wire::{Msg, Rpc};
use fg_store::objstore::Store;
use futures::future::BoxFuture;
use std::sync::Arc;

/// `_id` and int columns.
fn rows(ids: &[&str], columns: &[(&str, &[i64])]) -> RecordBatch {
    let id: ArrayRef = Arc::new(StringArray::from_iter_values(ids));
    let cols = columns.iter().map(|(n, v)| (*n, Arc::new(Int64Array::from(v.to_vec())) as ArrayRef));
    RecordBatch::try_from_iter([("_id", id)].into_iter().chain(cols)).unwrap()
}

/// Defines `table` as the literal `rows`, sent as one frame.
async fn define(cx: &Ctx<'_>, table: &str, rows: &RecordBatch) -> Result<()> {
    crate::literal::sync(cx, table, Box::pin(futures::stream::iter([Ok(rows.clone())]))).await.map(drop)
}

/// An update's row: the values it sets, with no system column (those are reserved).
fn set(columns: &[(&str, &[i64])]) -> RecordBatch {
    let cols = columns.iter().map(|(n, v)| (*n, Arc::new(Int64Array::from(v.to_vec())) as ArrayRef));
    RecordBatch::try_from_iter(cols).unwrap()
}

#[test]
fn edit_rules() {
    // A missing id fails before anything is written, so no version is made.
    let missing = found(&["a".into(), "b".into()], &rows(&["a"], &[("x", &[1])]));
    assert!(matches!(missing, Err(Error::NotFound(e)) if e.contains("\"b\"")));
    let nothing = RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty()));
    assert!(matches!(found(&["b".into()], &nothing), Err(Error::NotFound(_))), "a scan that matched nothing");
    // An update needs a value; the columns it does not name keep theirs.
    let old = rows(&["a"], &[("x", &[1]), ("z", &[7])]);
    assert!(matches!(merge(&old, &rows(&["a"], &[])), Err(Error::Invalid(_))));
    let new = merge(&old, &rows(&["a"], &[("x", &[2])])).unwrap();
    assert_eq!(new, rows(&["a"], &[("x", &[2]), ("z", &[7])]));
    // A literal re-inserts from its first difference; an unchanged literal makes no version.
    let lit = |ids: &[&str], x: &[i64]| rows(ids, &[("x", x)]);
    let cases = [
        (lit(&["a", "b"], &[1, 2]), lit(&["a", "b"], &[1, 2]), None),
        (lit(&["a", "b", "c"], &[1, 2, 3]), lit(&["a", "b", "c"], &[1, 5, 3]), Some(1)),
        (lit(&["a", "b"], &[1, 2]), lit(&["a", "X", "b"], &[1, 9, 2]), Some(1)),
        (lit(&["a"], &[1]), lit(&["a", "b"], &[1, 2]), Some(1)),
        (lit(&["a", "b"], &[1, 2]), lit(&["a"], &[1]), Some(1)),
        (lit(&["a"], &[1]), rows(&["a"], &[("y", &[1])]), Some(0)),
    ];
    for (old, new, k) in cases {
        assert_eq!(first_difference(&old, &new), k, "{old:?} -> {new:?}");
    }
    // Carried cells are those of recipes reading no changed column, nor a column that recomputes.
    let changed = changed(&old, 0, &new, 0);
    assert_eq!(changed, ["x".to_owned()].into());
    let args = |a: &[&str]| a.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let (p, y, w, c) = (args(&["y"]), args(&["x"]), args(&["z"]), args(&[]));
    let recipes = [("p", &p[..]), ("y", &y[..]), ("w", &w[..]), ("c", &c[..])];
    assert_eq!(carried(recipes, &changed), ["w", "c"], "p reads y, which reads x");
    let dropped = rows(&["a"], &[("x", &[1])]);
    assert_eq!(
        super::changed(&old, 0, &dropped, 0),
        ["z".to_owned()].into(),
        "a column the new row lacks changed"
    );
    // `_id` is the string form of a literal's `id`; a null or repeated id fails naming it.
    let lit = |id: ArrayRef| keyed(&RecordBatch::try_from_iter([("id", id)]).unwrap());
    assert_eq!(lit(Arc::new(Int64Array::from(vec![7]))).unwrap().column(0).as_string::<i32>().value(0), "7");
    let dup = lit(Arc::new(StringArray::from(vec!["d", "e", "d"])));
    assert!(matches!(dup, Err(Error::Invalid(e)) if e.contains("\"d\"")), "dup");
}

#[tokio::test]
async fn single_row_edits_read_only_their_rows_fragment() {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let catalog = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    let cx = Ctx { store: &store, catalog: &catalog, blocks: &Blocks::new(catalog.clone()) };
    define(&cx, "t", &rows(&["a", "b"], &[("x", &[1, 2])])).await.unwrap();
    for (id, x) in [("c", 3), ("d", 4)] {
        append(&cx, "t", &rows(&[id], &[("x", &[x])])).await.unwrap();
    }
    let t = catalog.table_id("t").await.unwrap().unwrap();
    let files = catalog.files(t, catalog.head(t).await.unwrap().unwrap()).await.unwrap();
    let (c, tails): (_, Vec<_>) =
        (files[1].id, files.iter().map(|f| (f.id, f.tail_start..f.tail_end)).collect());
    // Other fragments are probed in their `_id` runs, in their tails; an update reads only its
    // row's own, and a delete reads no row (its addresses come from the key map).
    let (row, gone) = (set(&[("x", &[9])]), ["d".to_owned()]);
    let edits: [(Option<FileId>, BoxFuture<Result<()>>); 2] =
        [(Some(c), Box::pin(update(&cx, "t", "c", &row))), (None, Box::pin(delete(&cx, "t", &gone)))];
    for (own, edit) in edits {
        s.faults.take_requests();
        edit.await.unwrap();
        for r in s.faults.take_requests().iter().filter(|r| r.op == fg_testkit::Op::Get) {
            let at =
                |(id, _): &&(FileId, std::ops::Range<u64>)| r.path.ends_with(&format!("/f{}.lance", id.0));
            let Some((id, tail)) = tails.iter().find(at) else { continue };
            let in_tail = tail.start <= r.range.start && r.range.end <= tail.end;
            assert!(in_tail || Some(*id) == own, "{r:?}");
        }
    }
    let q = "SELECT CAST(string_agg(concat(_id, x), ',' ORDER BY _pos) AS VARCHAR) FROM t";
    let all = crate::sql_srv::query(&store, &catalog, q).await.unwrap();
    assert_eq!(all[0].column(0).as_string::<i32>().value(0), "a1,b2,c9");
}

#[tokio::test]
async fn written_rows_carry_their_row_stamp() {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let catalog = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    let cx = Ctx { store: &store, catalog: &catalog, blocks: &Blocks::new(catalog.clone()) };
    define(&cx, "t", &rows(&["a", "b"], &[("x", &[1, 2])])).await.unwrap();
    append(&cx, "t", &rows(&["c"], &[("x", &[3])])).await.unwrap();
    update(&cx, "t", "a", &set(&[("x", &[9])])).await.unwrap();
    let t = catalog.table_id("t").await.unwrap().unwrap();
    let all = read(&cx, t, &["a", "b", "c"]).await.unwrap();
    let pos = fg_model::ids::Pos::from_arrow(all.column_by_name("_pos").unwrap().as_list::<i32>()).unwrap();
    let h = all.column_by_name("__fg_h").expect("__fg_h is stored").as_fixed_size_binary();
    let ids = all.column_by_name("_id").unwrap().as_string::<i32>();
    for (i, p) in pos.iter().enumerate() {
        let at = h.value(i) == fg_logic::keys::row_stamp(p.0[0], p.0[1] as u64).0;
        assert_eq!(at, ids.value(i) != "a", "row {i} at {p:?}: an update keeps the position, not the stamp");
    }
    assert_eq!(pos.len(), 3);
    crate::literal::rewrite(&cx, t, &crate::tables::Reshape::Recompute(&[])).await.unwrap();
    let after = read(&cx, t, &["a", "b", "c"]).await.unwrap();
    let after = after.column_by_name("__fg_h").unwrap().as_fixed_size_binary();
    assert!((0..3).all(|i| after.value(i) != h.value(i)), "a renamed input restamps: streams read anew");
}

#[tokio::test]
async fn client_rows_must_widen_to_the_stored_types() {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let catalog = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    let cx = Ctx { store: &store, catalog: &catalog, blocks: &Blocks::new(catalog.clone()) };
    define(&cx, "t", &rows(&["a"], &[("x", &[1])])).await.unwrap();
    let one = |ids: &[&str], x: ArrayRef| {
        RecordBatch::try_from_iter([("_id", Arc::new(StringArray::from(ids.to_vec())) as ArrayRef), ("x", x)])
    };
    let (int32, float) = (arrow_array::Int32Array::from(vec![2]), arrow_array::Float64Array::from(vec![0.5]));
    append(&cx, "t", &one(&["b"], Arc::new(int32)).unwrap()).await.expect("Int32 widens to Int64");
    let (t, text) = (catalog.table_id("t").await.unwrap().unwrap(), Arc::new(StringArray::from(vec!["one"])));
    let (head, text) = (catalog.head(t).await.unwrap(), |id: &str| one(&[id], text.clone()).unwrap());
    // A redefinition retypes instead (`literal::tests`): only appends and updates must widen.
    let wrong = [
        append(&cx, "t", &text("c")).await,
        update(
            &cx,
            "t",
            "a",
            &RecordBatch::try_from_iter([("x", Arc::new(StringArray::from(vec!["one"])) as ArrayRef)])
                .unwrap(),
        )
        .await,
    ];
    for w in wrong {
        assert!(matches!(&w, Err(Error::Invalid(e)) if e.contains("column x")), "{w:?}");
    }
    let same = one(&["a", "b"], Arc::new(arrow_array::Int32Array::from(vec![1, 2]))).unwrap();
    define(&cx, "t", &same).await.expect("the same values as Int32 are no change");
    assert_eq!(catalog.head(t).await.unwrap(), head, "nothing written");
    // A float appended to a stored int column widens it (tests.md `a_column_widens_across_jobs_and_appends`).
    append(&cx, "t", &one(&["c"], Arc::new(float)).unwrap()).await.expect("Int64 widens to Float64");
}

#[tokio::test]
async fn an_all_null_column_takes_the_type_of_its_first_values() {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let catalog = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    let cx = Ctx { store: &store, catalog: &catalog, blocks: &Blocks::new(catalog.clone()) };
    let id = |v: &str| Arc::new(StringArray::from(vec![v])) as ArrayRef;
    let nothing: ArrayRef = Arc::new(arrow_array::NullArray::new(1));
    define(
        &cx,
        "t",
        &RecordBatch::try_from_iter_with_nullable([("_id", id("a"), true), ("f", nothing, true)]).unwrap(),
    )
    .await
    .unwrap();
    let tag = std::collections::HashMap::from([("fg".to_owned(), "blob".to_owned())]);
    let f = arrow_schema::Field::new("f", arrow_schema::DataType::Utf8, true).with_metadata(tag.clone());
    let schema = arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("_id", arrow_schema::DataType::Utf8, true),
        f,
    ]);
    let b = RecordBatch::try_new(Arc::new(schema), vec![id("b"), Arc::new(StringArray::from(vec!["x"]))])
        .unwrap();
    append(&cx, "t", &b).await.expect("an all-null column takes its first type");
    let got = crate::sql_srv::query(&store, &catalog, "SELECT _id, f FROM t ORDER BY _id").await.unwrap();
    assert_eq!(got[0].schema().field(1).metadata(), &tag, "the codec tag comes with the type");
    let f = got.iter().flat_map(|b| b.column(1).as_any().downcast_ref::<StringArray>().unwrap().iter());
    assert_eq!(
        f.map(|v| v.map(str::to_owned)).collect::<Vec<_>>(),
        [None, Some("x".into())],
        "old rows read null"
    );
}

#[tokio::test]
async fn a_define_that_raises_leaves_no_table() {
    let (c, _s) = coordinator().await;
    let define = |name: &str| Rpc::Define { table: name.into(), options: Default::default() };
    let id: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
    let dup: ArrayRef = Arc::new(StringArray::from(vec!["x", "x"]));
    let reserved = RecordBatch::try_from_iter([("id", id), ("_id", dup)]).unwrap();
    assert!(c.control(define("s"), vec![reserved]).await.is_err(), "a reserved column is refused");
    let empty = RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty()));
    c.control(define("e"), vec![empty]).await.expect("an empty literal defines an empty table");
    let names: Vec<String> = c.0.catalog.tables().await.unwrap().into_iter().map(|t| t.name).collect();
    assert!(!names.contains(&"s".to_owned()), "the refused define left no table: {names:?}");
    assert!(names.contains(&"e".to_owned()), "{names:?}");
}

#[tokio::test]
async fn dropping_an_input_column_waits_for_the_tables_lock() {
    // R2-2: the drop wrote t's next Lance manifest with no lock, racing appends and rounds on t.
    let (c, _store) = coordinator().await;
    let t = c.0.table("t").await.unwrap();
    let five = std::time::Duration::from_secs(5);
    fg_testkit::eventually(five, async || c.0.locks.holders(t) <= 1).await; // the define's system check
    let (head, edit) = (c.0.catalog.head(t).await.unwrap(), c.0.locks.lock([t]).await);
    let drop_x = c.control(Rpc::DeleteRecipe { table: "t".into(), column: "x".into() }, vec![]);
    tokio::pin!(drop_x);
    tokio::select! {
        r = &mut drop_x => panic!("x was dropped while t was held: {:?}", r.map(|_| ())),
        () = fg_testkit::eventually(five, async || c.0.locks.holders(t) >= 3) => {}
    }
    assert_eq!(c.0.catalog.head(t).await.unwrap(), head);
    drop(edit);
    drop_x.await.unwrap();
    assert_ne!(c.0.catalog.head(t).await.unwrap(), head, "then x is dropped");
}

#[tokio::test]
async fn request_rows_past_the_cap_are_refused_unbuffered() {
    // R1-6: `rpc` kept every request batch, without bound, before handling the request.
    let (c, _store) = coordinator().await;
    let (client, link) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let served = c.clone();
    tokio::spawn(async move { served.serve_client(client, None).await });
    let s = link.open("rpc/0").await.unwrap();
    s.send(Msg::Rpc(Rpc::Append { table: "t".into() })).await.unwrap();
    let big: arrow_array::ArrayRef = Arc::new(arrow_array::UInt8Array::from(vec![0u8; 1 << 20]));
    let batch = RecordBatch::try_from_iter([("x", big)]).unwrap();
    let mut refused = None;
    for _ in 0..=crate::literal::REQUEST_BYTES >> 20 {
        if s.send(Msg::Batch(batch.clone())).await.is_err() {
            break;
        }
    }
    let deadline = std::time::Duration::from_secs(5);
    while let Ok(got) = tokio::time::timeout(deadline, s.recv()).await {
        let end = !matches!(got, Ok(Some(_)));
        refused = Some(format!("{got:?}"));
        if end {
            break;
        }
    }
    let refused = refused.unwrap_or_default();
    assert!(refused.contains("MiB"), "the request is refused naming the cap: {refused}");
}

#[tokio::test]
async fn small_client_blobs_pack_together() {
    use arrow_array::{ArrayRef, LargeBinaryArray, StringArray};
    let (c, store) = coordinator().await;
    let payloads: Vec<Vec<u8>> = (0..50u8).map(|i| vec![i; 64]).collect();
    let hashes: Vec<String> = payloads.iter().map(|p| crate::blobs::hash(p)).collect();
    let h: ArrayRef = Arc::new(StringArray::from(hashes.clone()));
    let b: ArrayRef = Arc::new(LargeBinaryArray::from_iter_values(payloads.iter()));
    let batch = RecordBatch::try_from_iter([("hash", h), ("bytes", b)]).unwrap();
    store.faults.take_requests();
    c.0.put_blobs(&[batch], false).await.unwrap();
    let puts: Vec<_> = store
        .faults
        .take_requests()
        .into_iter()
        .filter(|r| r.op == fg_testkit::Op::Put && r.path.contains("blobs/"))
        .collect();
    assert_eq!(puts.len(), 1, "50 small client blobs share one pack PUT, got {}", puts.len());
    for (i, hash) in hashes.iter().enumerate() {
        let span = fg_model::formats::blob_span(&c.0.blob_at(hash).await.unwrap().expect("remembered"));
        let got = crate::blobs::read(&c.0.store, span, 0..64).await.unwrap();
        assert_eq!(got.as_ref(), payloads[i].as_slice());
    }
}

#[tokio::test]
async fn create_only_upsert_and_delete_where() {
    let (c, _store) = coordinator().await;
    let create_only = fg_model::rpc::TableOptions { create_only: true, ..Default::default() };

    // 1. create_only refuses overwriting an already-existing non-empty table, naming its row count.
    let err = c
        .control(
            Rpc::Define { table: "t".into(), options: create_only.clone() },
            vec![rows(&["z"], &[("x", &[9])])],
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("2 rows"), "error should include existing row count: {err}");

    // create_only succeeds on a new table.
    let init = rows(&["r1", "r2"], &[("x", &[10, 20])]);
    c.control(Rpc::Define { table: "u".into(), options: create_only.clone() }, vec![init]).await.unwrap();

    // 2. Upsert updates existing _id ("r2") and appends new _id ("r3").
    let up = rows(&["r2", "r3"], &[("x", &[200, 300])]);
    c.control(Rpc::Upsert { table: "u".into() }, vec![up]).await.unwrap();

    let query = |q: &str| Rpc::Sql { query: q.into(), params: "null".into(), ir: None };
    let read = async |q: &str| -> Vec<(String, i64)> {
        let batches = c.control(query(q), vec![]).await.unwrap().rows;
        batches
            .iter()
            .flat_map(|b| {
                let ids = b.column_by_name("_id").unwrap().as_string::<i32>();
                let xs = b.column_by_name("x").unwrap().as_primitive::<arrow_array::types::Int64Type>();
                (0..b.num_rows()).map(move |i| (ids.value(i).to_owned(), xs.value(i)))
            })
            .collect()
    };
    assert_eq!(
        read("SELECT _id, x FROM u ORDER BY _id").await,
        vec![("r1".into(), 10), ("r2".into(), 200), ("r3".into(), 300)]
    );

    // 3. DeleteWhere deletes only rows matching the predicate, and is a no-op when 0 match.
    c.control(Rpc::DeleteWhere { table: "u".into(), predicate: "x >= 200".into() }, vec![]).await.unwrap();
    assert_eq!(read("SELECT _id, x FROM u ORDER BY _id").await, vec![("r1".into(), 10)]);
    c.control(Rpc::DeleteWhere { table: "u".into(), predicate: "x > 9999".into() }, vec![]).await.unwrap();
    assert_eq!(read("SELECT _id, x FROM u ORDER BY _id").await, vec![("r1".into(), 10)]);
}

#[tokio::test]
async fn tag_pins_job_and_resolves_for_version_as_of() {
    let (c, _store) = coordinator().await;
    let job = crate::leases::tests::run(&c).await;
    let t = c.0.table("t").await.unwrap();
    let head = c.0.catalog.head(t).await.unwrap().unwrap();
    let files = c.0.catalog.files(t, head).await.unwrap();
    let lance = c.0.catalog.lance_version(t, head).await.unwrap().unwrap_or(head);
    let adv = crate::catalog::Advance {
        table: t,
        from: Some(head),
        to: head + 1,
        lance: Some(lance),
        kind: fg_model::record::VersionKind::Job,
        rows: 2,
        job: Some(job),
        files,
        coverage: vec![],
        stats: vec![],
    };
    c.0.catalog
        .commit(&crate::catalog::RoundRecord { round: 1, advances: vec![adv], ..Default::default() })
        .await
        .unwrap();
    c.control(Rpc::Append { table: "t".into() }, vec![rows(&["c"], &[("x", &[99])])]).await.unwrap();
    assert!(
        c.control(Rpc::Tag { job: fg_model::ids::JobId(9999), tag: "nope".into() }, vec![]).await.is_err()
    );
    c.control(Rpc::Tag { job, tag: "v1".into() }, vec![]).await.unwrap();
    assert!(c.0.catalog.job(job).await.unwrap().unwrap().pinned);
    let q = Rpc::Sql {
        query: "SELECT _id FROM t FOR VERSION AS OF 'v1' ORDER BY _id".into(),
        params: "null".into(),
        ir: None,
    };
    let batches = c.control(q, vec![]).await.unwrap().rows;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
}
