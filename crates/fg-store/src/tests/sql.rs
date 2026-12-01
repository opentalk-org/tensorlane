use super::*;
use serde_json::json;

#[tokio::test]
async fn rewrite_versions_and_params() {
    let named = json!({"n": 3, "who": "o'k", "on": true});
    let named = Params::Named(named.as_object().unwrap().clone());
    let positional = Params::Positional(vec![json!(1.5), json!(null)]);
    let none = &Params::None;
    let cases = [
        ("SELECT * FROM t FOR VERSION AS OF 3", none, r#"SELECT * FROM "t@3""#),
        ("select x from t for version as of 'job-7'", none, r#"select x from "t@job-7""#),
        ("SELECT * FROM t FOR VERSION AS OF 'call-9' , u", none, r#"SELECT * FROM "t@call-9" , u"#),
        ("SELECT * FROM t FOR VERSION AS OF 'best'", none, r#"SELECT * FROM "t@best""#),
        ("SELECT n = :n AND who = :who AND :on", &named, "SELECT n = 3 AND who = 'o''k' AND TRUE"),
        ("SELECT $1, $2", &positional, "SELECT 1.5, NULL"),
        ("SELECT ?, ?", &positional, "SELECT 1.5, NULL"),
        ("SELECT x::int, 'a''b'", none, "SELECT x::int, 'a''b'"),
        // Placeholders only where the tokenizer sees one: never in strings, comments or slices.
        ("SELECT ':n', '$1', '?' -- :n $1 ?\n, 1", &named, "SELECT ':n', '$1', '?' -- :n $1 ?\n, 1"),
        (
            "SELECT a[1:n], a[:n] FROM t WHERE x IN (:n, :n)",
            &named,
            "SELECT a[1:n], a[:n] FROM t WHERE x IN (3, 3)",
        ),
        ("SELECT * FROM public.t FOR VERSION AS OF 3", none, r#"SELECT * FROM public."t@3""#),
        (r#"SELECT * FROM t FOR VERSION AS OF 'a"b'"#, none, r#"SELECT * FROM "t@a""b""#),
    ];
    for (sql, params, want) in cases {
        assert_eq!(rewrite(sql, params).unwrap(), want, "{sql}");
    }
    assert!(rewrite("SELECT :missing", &named).is_err());
    assert!(rewrite("SELECT * FROM t FOR VERSION AS OF x", none).is_err());
    let pinned = crate::sqltext::pinned("SELECT * FROM t FOR VERSION AS OF 2 JOIN u ON $1", &positional);
    assert_eq!(pinned.unwrap(), [("t".to_owned(), "2".to_owned())], "what GC keeps for a stored view");
    assert!(matches!(Params::from_json("[1]"), Ok(Params::Positional(_))) && Params::from_json("3").is_err());
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let catalog = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    catalog.create_table("t").await.unwrap();
    let writes = ["CREATE TABLE z AS SELECT 1", "INSERT INTO t VALUES (1, 2)", "DELETE FROM t", "SET x = 1"];
    for q in writes.into_iter().chain(["EXPLAIN DELETE FROM t", "SHOW TABLES", "DESCRIBE t"]) {
        let err = query(&store, &catalog, q).await.unwrap_err().to_string();
        let named = q.trim_start_matches("EXPLAIN ").split_whitespace().take(2).all(|w| err.contains(w));
        assert!(err.contains("SQL is read-only") && named, "non-queries are rejected, named: {q}: {err}");
    }
    assert!(!query(&store, &catalog, "EXPLAIN ANALYZE SELECT * FROM t").await.unwrap().is_empty());
    let cases = [
        ("SELECT * FROM t", "_id"),
        ("SELECT _job, * FROM t", "_job,_id"),
        ("EXPLAIN SELECT * FROM t", "plan_type,plan"),
        ("SELECT *, _pos FROM t AS a ORDER BY _pos", "_id,_pos"),
        ("SELECT a.* FROM t a JOIN fg.tables USING (_id)", "_id"),
        ("WITH t AS (SELECT _pos FROM t) SELECT * FROM t", "_pos"),
        ("SELECT table_name FROM information_schema.tables", "table_name"),
        (
            "SELECT * FROM (SELECT * FROM fg.versions) EXCEPT SELECT * FROM fg.versions",
            "table_name,version,job,committed,rows,_id",
        ),
    ];
    for (q, want) in cases {
        let df = plan(&store, &catalog, &Default::default(), q, none).await.unwrap();
        let fields: Vec<&str> = df.schema().fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(fields.join(","), want, "{q}");
    }
    // `*` hides system columns over any FROM item the planner resolves (R1-13).
    catalog.create_table("Upper").await.unwrap();
    let anywhere = [
        "SELECT * FROM (t JOIN fg.tables USING (_id))",
        "SELECT * FROM (SELECT * FROM t)",
        "SELECT * FROM t CROSS JOIN unnest(make_array(1, 2))",
        "SELECT * FROM public.t",
        "SELECT * FROM datafusion.public.t",
        r#"SELECT * FROM "Upper""#,
        r#"SELECT u.* FROM "Upper" AS u"#,
        "SELECT * FROM Upper", // names match as written, as `p.get` and `p.table` name them
    ];
    for q in anywhere {
        let df = plan(&store, &catalog, &Default::default(), q, none).await.unwrap();
        let shown: Vec<&str> = df.schema().fields().iter().map(|f| f.name().as_str()).collect();
        assert!(
            shown.contains(&"_id") && shown.iter().all(|f| !f.starts_with('_') || *f == "_id"),
            "{q}: {shown:?}"
        );
    }
}

#[test]
fn a_blob_column_reads_as_its_hash() {
    use arrow_array::{Array, ArrayRef, FixedSizeBinaryArray, Int64Array, StringArray, StructArray};
    use arrow_schema::{DataType, Field, Fields, Schema};
    use std::sync::Arc;
    let fields = Fields::from(vec![
        Field::new("hash", DataType::Utf8, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("at", DataType::FixedSizeBinary(16), true),
    ]);
    let at = FixedSizeBinaryArray::try_from_sparse_iter_with_size([Some([1u8; 16]), None].into_iter(), 16)
        .unwrap();
    let hashes: ArrayRef = Arc::new(StringArray::from(vec![Some("ab"), None]));
    let names: ArrayRef = Arc::new(StringArray::from(vec![Some("a.zip"), None]));
    let blob =
        StructArray::new(fields.clone(), vec![hashes, names, Arc::new(at)], Some(vec![true, false].into()));
    let tag = std::collections::HashMap::from([("fg".to_owned(), "blob".to_owned())]);
    let f = Field::new("f", DataType::Struct(fields), true).with_metadata(tag);
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true), f]));
    let x: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
    let batch = RecordBatch::try_new(schema, vec![x.clone(), Arc::new(blob)]).unwrap();
    let out = blob_hashes(batch).unwrap();
    assert_eq!(out.schema().field(1), &Field::new("f", DataType::Utf8, true), "no struct, no tag");
    assert_eq!((out.column(0), out.column(1).is_null(1)), (&x, true));
    assert_eq!(out.column(1).as_any().downcast_ref::<StringArray>().unwrap().value(0), "ab");
}

#[test]
fn a_table_ref_keeps_case_and_puts_system_tables_in_fg() {
    // Parts writing `fg.calls` were validated against a bare `"fg.calls"`, a table no session has.
    use datafusion::common::TableReference;
    assert_eq!(table_ref("fg.calls"), TableReference::partial("fg", "calls"));
    assert_eq!(table_ref("Tin"), TableReference::bare("Tin"));
}

#[test]
fn a_view_is_its_canonical_statement() {
    let plain = canonical("SELECT _id, x FROM t", &Params::None).unwrap();
    let reformatted = "-- Rows of t.\nselect _id,\n       x  FROM t  -- all of them\n";
    assert_eq!(canonical(reformatted, &Params::None).unwrap(), plain, "whitespace, comments, keyword case");
    let pinned = canonical(
        "SELECT _id FROM Tin FOR VERSION AS OF $1 WHERE x > $2",
        &Params::from_json("[3, 1]").unwrap(),
    );
    assert_eq!(pinned.unwrap(), r#"SELECT _id FROM "Tin@3" WHERE x > 1"#, "names as written, params bound");
    assert!(canonical("SELECT 1; SELECT 2", &Params::None).is_err());
}

#[tokio::test]
async fn an_ordered_scan_reads_its_fragments_concurrently_and_merges_them_without_copying() {
    // 2 MiB that do not compress.
    let noise = |seed: i64| {
        let mut x = seed as u64 * 2654435761 + 1;
        (0..1 << 21)
            .map(|_| {
                x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                (x >> 56) as u8
            })
            .collect::<Vec<u8>>()
    };
    // A scan in `_pos` order must not pay a round trip per fragment (a 64 MiB literal is 3) nor
    // copy fragments that are already in order, and fragments out of order still read sorted.
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let catalog = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    let rows = |at: Vec<i64>| {
        let id: arrow_array::ArrayRef =
            Arc::new(arrow_array::StringArray::from_iter_values(at.iter().map(|i| format!("r{i}"))));
        let pos: Vec<fg_model::ids::Pos> = at.iter().map(|i| fg_model::ids::Pos(vec![0, *i])).collect();
        let pos: arrow_array::ArrayRef = Arc::new(fg_model::ids::Pos::to_arrow(&pos));
        let b: arrow_array::ArrayRef =
            Arc::new(arrow_array::BinaryArray::from_iter_values(at.iter().map(|i| noise(*i))));
        RecordBatch::try_from_iter([("_id", id), ("_pos", pos), ("b", b)]).unwrap()
    };
    let mixed = vec![
        (20..24).collect(),
        (0..16).step_by(2).collect(),
        (1..16).step_by(2).collect(),
        (16..20).collect(),
    ];
    let three = vec![(0..8).collect(), (8..16).collect(), (16..24).collect()];
    for (name, parts) in [("one", vec![(0..24).collect::<Vec<i64>>()]), ("three", three), ("mixed", mixed)] {
        let t = catalog.create_table(name).await.unwrap();
        let mut files = vec![];
        for (i, at) in parts.into_iter().enumerate() {
            let id = fg_model::ids::FileId(16 + i as u64);
            files.push(crate::tables::write_fragment(&store, t, id, &rows(at)).await.unwrap());
        }
        let change = crate::tables::Change { table: t, files, deletes: vec![], job: None };
        crate::commit::commit(&store, &catalog, &[change]).await.unwrap();
    }
    let plan = query(&store, &catalog, "EXPLAIN SELECT b FROM three ORDER BY _pos").await.unwrap();
    let plan =
        lance::deps::datafusion::arrow::util::pretty::pretty_format_batches(&plan).unwrap().to_string();
    assert!(!plan.contains("SortPreservingMergeExec") && !plan.contains("SortExec"), "{plan}");
    let got = query(&store, &catalog, "SELECT _id FROM mixed ORDER BY _pos").await.unwrap();
    let got = lance::deps::datafusion::arrow::compute::concat_batches(&got[0].schema(), &got).unwrap();
    let want: Vec<String> = (0..24).map(|i| format!("r{i}")).collect();
    assert_eq!(
        got.column(0).as_any().downcast_ref::<arrow_array::StringArray>().unwrap(),
        &arrow_array::StringArray::from(want)
    );
    let rtt = std::time::Duration::from_millis(100);
    s.faults.inject(fg_testkit::Op::Get, "tables/", fg_testkit::Action::Delay(rtt));
    let mut serial = vec![];
    for name in ["one", "three"] {
        let (node, start) =
            (Store::new(Arc::new(s.faults.clone()), &s.url).unwrap(), std::time::Instant::now());
        let got = query(&node, &catalog, &format!("SELECT b FROM {name} ORDER BY _pos")).await.unwrap();
        assert_eq!(got.iter().map(RecordBatch::num_rows).sum::<usize>(), 24);
        serial.push((start.elapsed().as_millis() + rtt.as_millis() / 2) / rtt.as_millis());
    }
    assert!(serial[1] <= serial[0], "round trips in a row, 1 fragment vs 3: {serial:?}");
}
