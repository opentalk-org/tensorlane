use super::*;
use arrow_array::{Int64Array, StringArray};
use fg_model::edge::CommitOp;
use fg_model::formats::CellRun;
use fg_model::ids::Pos;
use fg_store::commit::StoreCatalog;

fn cell_file(t: TableId, id: u64, frag: FileId, col: &str, op: Key) -> File {
    File {
        table_id: t,
        id: FileId(id),
        fragment: frag,
        column_name: Some(col.into()),
        op_key: Some(op),
        value_type: None,
        version: 1,
        rows: 1,
        tail_start: 0,
        tail_end: 0,
        size: 0,
        retired: None,
        extra: String::new(),
        span: String::new(),
    }
}

#[tokio::test]
async fn multi_cellrun_merge_and_ext_parquet_overlay() {
    let tmp = fg_testkit::TempStore::default();
    let store = Store::connect(&tmp.url, &[]).unwrap();
    let (t, fid, op) = (TableId(1), FileId(1), Key([7; 16]));
    let base = RecordBatch::try_from_iter([
        ("_id", Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef),
        ("x", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
        ("unused", Arc::new(Int64Array::from(vec![9, 9, 9])) as ArrayRef),
    ])
    .unwrap();
    let wf = crate::storage::write_fragment(&store, t, fid, &base).await.unwrap();
    let base_file = File {
        table_id: t,
        id: fid,
        fragment: fid,
        column_name: None,
        op_key: None,
        value_type: None,
        version: 1,
        rows: wf.rows,
        tail_start: wf.tail.start,
        tail_end: wf.tail.end,
        size: wf.size,
        retired: None,
        extra: serde_json::to_string(&wf.extra).unwrap(),
        span: String::new(),
    };
    let mk_run = |offs: Vec<u32>, vals: Vec<i64>| CellRun {
        fragment: fid,
        column: "y".into(),
        op_key: op,
        recipe: Key::default(),
        offsets: offs,
        keys: vec![Key([1; 16]); vals.len()],
        failed: vec![],
        values: Arc::new(Int64Array::from(vals)),
        value_meta: Default::default(),
    };
    let c10 = crate::storage::write_cell_run(&store, t, FileId(10), &mk_run(vec![0, 1], vec![10, 20]), &[])
        .await
        .unwrap();
    let c11 =
        crate::storage::write_cell_run(&store, t, FileId(11), &mk_run(vec![2], vec![30]), &[]).await.unwrap();
    let mut f10 = cell_file(t, 10, fid, "y", op);
    f10.extra = serde_json::to_string(&c10.extra).unwrap();
    let mut f11 = cell_file(t, 11, fid, "y", op);
    f11.extra = serde_json::to_string(&c11.extra).unwrap();
    let files = vec![base_file, f10, f11];
    let rdr = FragmentReader::open(&store, t, 1, files.clone(), (vec![], &BTreeMap::new())).await.unwrap();
    let req: BTreeSet<String> = ["x".into(), "y".into()].into();
    let b = one_batch(rdr.read(fid, Some(&req)).await.unwrap().try_collect().await.unwrap()).unwrap();
    assert!(b.column_by_name("unused").is_none());
    let y = b.column_by_name("y").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(y.values(), &[10, 20, 30]);
    // Verify overlay works on chunked batches with non-zero _rowaddr offsets (as ext_parquet yields).
    let overlays = rdr.load_overlays(fid, Some(&req)).await.unwrap();
    let chunk = attach_addr(base.slice(0, 3), fid).unwrap().slice(1, 2);
    let b2 = apply_overlays(chunk, &overlays, Some(&req)).unwrap();
    assert!(b2.column_by_name("unused").is_none());
    let y2 = b2.column_by_name("y").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(y2.values(), &[20, 30]);
}

#[tokio::test]
async fn del_bitmap_merge_filter_version_diff_and_standalone_blob() {
    let tmp = fg_testkit::TempStore::default();
    let store = Store::connect(&tmp.url, &[]).unwrap();
    let cat = StoreCatalog::open(tmp.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    let (t, fid) = (TableId(3), FileId(1));
    let rows = RecordBatch::try_from_iter([
        ("_id", Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef),
        ("_pos", Arc::new(Pos::to_arrow(&[Pos(vec![0, 0]), Pos(vec![0, 1]), Pos(vec![0, 2])])) as ArrayRef),
    ])
    .unwrap();
    let (_, v1) = commit_fragment(&store, &cat, t, fid, &rows).await.unwrap();
    let del = |o, d| CommitOp::DeleteRows {
        source_id: format!("t{}", t.0),
        seq: fid.0,
        del_seq: d,
        added_offsets: vec![o],
        spilled_hash: None,
    };
    let v2 = cat.commit(&store, vec![del(0, 1)], 0).await.unwrap().seq;
    let v3 = cat.commit(&store, vec![del(2, 2)], 0).await.unwrap().seq;
    let diff = version_diff(&store, t, v1, v3).await.unwrap();
    assert_eq!(
        diff.deleted,
        vec![(RowAddr::new(fid, 0), Pos(vec![0, 0])), (RowAddr::new(fid, 2), Pos(vec![0, 2]))]
    );
    let scanned =
        one_batch(scan_after(&store, t, v3, None, &["_id"]).await.unwrap().try_collect().await.unwrap())
            .unwrap();
    assert_eq!(
        scanned.column_by_name("_id").unwrap().as_any().downcast_ref::<StringArray>().unwrap().value(0),
        "b"
    );
    assert_eq!(scanned.num_rows(), 1);
    let taken =
        take(&store, t, v3, &[RowAddr::new(fid, 0), RowAddr::new(fid, 1), RowAddr::new(fid, 2)], &["_id"])
            .await
            .unwrap();
    assert_eq!(taken.num_rows(), 1);
    assert_eq!(version_diff(&store, t, v2, v3).await.unwrap().deleted.len(), 1);
    let hash = "cd".repeat(32);
    let key = crate::publish::blobs::blob_key(&hash).unwrap();
    fg_store::store::write_standalone_blob_stream(&store, key, &[b"hello-standalone"]).await.unwrap();
    let sp = crate::publish::blobs::locate_blob(&store, &hash).await.unwrap().unwrap();
    assert_eq!(sp.pack, FileId(0));
    let got = crate::publish::blobs::read_blob_with_key(&store, Some(key), sp, 0..sp.len).await.unwrap();
    assert_eq!(&got[..], b"hello-standalone");
    let h2 = "ef".repeat(32);
    let k2 = crate::publish::blobs::blob_key(&h2).unwrap();
    let mut pw = crate::publish::blobs::PackWriter::new(FileId(42));
    pw.push(k2, bytes::Bytes::from_static(b"packed-payload"));
    let pf = pw.finish(&store).await.unwrap();
    let sp2 = crate::publish::blobs::locate_blob(&store, &h2).await.unwrap().unwrap();
    assert_eq!((sp2.pack, sp2.off, sp2.len), (FileId(42), 0, 14));
    assert_eq!(pf.tail.start, 14);
}
