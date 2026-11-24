use arrow::array::{Array, Int64Array, StringArray};

use super::*;
use crate::tables::columns::{SystemColumns, with_system_columns};

fn rows(ids: &[&str], vals: &[i64], start: u64) -> RecordBatch {
    let user = RecordBatch::try_from_iter([(
        "x",
        Arc::new(Int64Array::from(vals.to_vec())) as arrow::array::ArrayRef,
    )])
    .unwrap();
    with_system_columns(
        SystemColumns {
            ids: ids.iter().map(|s| s.to_string()).collect(),
            positions: (0..ids.len() as u64).map(|i| vec![start + i]).collect(),
            job: Some("job-1".into()),
            parents: None,
            call: None,
        },
        &user,
    )
    .unwrap()
}

#[tokio::test]
async fn the_latest_version_follows_commits_of_other_processes() {
    let tmp = fg_testing::TempStore::new();
    let (root, cache) = (tmp.store().to_str().unwrap().to_string(), tmp.cache());
    let (mine, theirs) = (
        Tables::new(Store::open(&root, &cache).await.unwrap()),
        Tables::new(Store::open(&root, &cache).await.unwrap()),
    );
    let row = |x: i64| {
        RecordBatch::try_from_iter([(
            "x",
            Arc::new(arrow::array::Int64Array::from(vec![x])) as ArrayRef,
        )])
        .unwrap()
    };
    mine.append_rows("t", vec![row(0)]).await.unwrap();
    assert_eq!(mine.latest_version("t").await.unwrap(), Some(1));
    for commits in [1, STEPS + 3] {
        let mut last = 0;
        for i in 0..commits {
            last = theirs
                .append_rows("t", vec![row(i as i64)])
                .await
                .unwrap()
                .unwrap();
        }
        assert_eq!(mine.latest_version("t").await.unwrap(), Some(last));
    }
    // GC removes the versions above a tagged one this process saw last.
    let seen = mine.latest_version("t").await.unwrap().unwrap();
    theirs.tag("t", "kept", seen).await.unwrap();
    for i in 0..3 {
        theirs.append_rows("t", vec![row(i)]).await.unwrap();
    }
    let ds = theirs.latest("t").await.unwrap().unwrap();
    let policy = lance::dataset::cleanup::CleanupPolicyBuilder::default()
        .before_timestamp(ds.version().timestamp)
        .error_if_tagged_old_versions(false)
        .build();
    theirs.removing_versions("t").unwrap();
    let removed = ds.cleanup_with_policy(policy).await.unwrap().old_versions;
    assert!(removed >= 2, "{removed}");
    assert_eq!(
        mine.latest_version("t").await.unwrap(),
        Some(ds.version().version)
    );
}

#[tokio::test]
async fn null_fields_inside_structs_and_lists_are_stored() {
    use arrow::array::{ListArray, NullArray, StructArray};
    use arrow::buffer::{NullBuffer, OffsetBuffer};
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    // A yield table mixing two types: the struct is NULL in one row, and one of its
    // fields is None in every row (type Null).
    let fields = vec![
        Field::new("step", DataType::Int64, true),
        Field::new("state", DataType::Null, true),
    ];
    let model = StructArray::try_new(
        fields.into(),
        vec![
            Arc::new(Int64Array::from(vec![Some(1), None])) as ArrayRef,
            Arc::new(NullArray::new(2)),
        ],
        Some(NullBuffer::from(vec![true, false])),
    )
    .unwrap();
    let empty = ListArray::try_new(
        Arc::new(Field::new("item", DataType::Null, true)),
        OffsetBuffer::new(vec![0, 0, 0].into()),
        Arc::new(NullArray::new(0)),
        None,
    )
    .unwrap();
    let user = RecordBatch::try_from_iter([
        ("model", Arc::new(model) as ArrayRef),
        ("words", Arc::new(empty) as ArrayRef),
    ])
    .unwrap();
    let b = with_system_columns(
        SystemColumns {
            ids: vec!["a".into(), "b".into()],
            positions: vec![vec![0], vec![1]],
            job: Some("job-1".into()),
            parents: None,
            call: None,
        },
        &user,
    )
    .unwrap();
    t.upsert_rows("y", vec![b]).await.unwrap().unwrap();
    let ds = t.latest("y").await.unwrap().unwrap();
    let schema = Schema::from(ds.schema());
    assert_eq!(
        schema.field_with_name("model").unwrap().data_type(),
        &DataType::Struct(vec![Field::new("step", DataType::Int64, true)].into())
    );
    let words = t
        .scan(&ds, Some(&["words".to_string()]), None, 64)
        .await
        .unwrap();
    let l = words[0]
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert_eq!((l.len(), l.value_length(0), l.null_count()), (2, 0, 0));
}

#[tokio::test]
async fn a_struct_gains_fields_between_commits() {
    use arrow::array::StructArray;
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    let batch = |id: &str, key: &str| {
        let extra = StructArray::try_new(
            vec![Field::new(key, DataType::Utf8, true)].into(),
            vec![Arc::new(StringArray::from(vec![key])) as ArrayRef],
            None,
        )
        .unwrap();
        let user = RecordBatch::try_from_iter([("extra", Arc::new(extra) as ArrayRef)]).unwrap();
        with_system_columns(
            SystemColumns {
                ids: vec![id.into()],
                positions: vec![vec![0]],
                job: Some("job-1".into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap()
    };
    t.upsert_rows("s", vec![batch("a", "x")]).await.unwrap();
    t.upsert_rows("s", vec![batch("b", "y")]).await.unwrap();
    let ds = t.latest("s").await.unwrap().unwrap();
    let DataType::Struct(fs) = Schema::from(ds.schema())
        .field_with_name("extra")
        .unwrap()
        .data_type()
        .clone()
    else {
        panic!("extra is a struct")
    };
    let names: Vec<&str> = fs.iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["x", "y"]);
    assert_eq!(ds.count_rows(None).await.unwrap(), 2);
}

#[tokio::test]
async fn opens_of_a_store_share_one_object_store() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    shares_one_object_store(store).await;
    // A bucket's store has the disk cache's wrapper: it must not make each open new.
    let store = Store::open("memory:///bucket/root", &tmp.cache())
        .await
        .unwrap();
    shares_one_object_store(store).await;
}

async fn shares_one_object_store(store: Store) {
    let t = Tables::new(store);
    t.upsert_rows("t", vec![rows(&["a"], &[1], 0)])
        .await
        .unwrap();
    t.upsert_rows("u", vec![rows(&["a"], &[1], 0)])
        .await
        .unwrap();
    t.latest("t").await.unwrap().unwrap();
    let built = t.store().lance().stores_built();
    for table in ["t", "u", "t", "u", "t"] {
        t.latest(table).await.unwrap().unwrap();
        t.upsert_rows(table, vec![rows(&["b"], &[2], 1)])
            .await
            .unwrap();
    }
    assert_eq!(
        t.store().lance().stores_built(),
        built,
        "no open or write built a store"
    );
    assert!(built <= 2, "{built} stores for one store's datasets");
}

#[tokio::test]
async fn columns_none_so_far_take_the_type_of_later_values() {
    use arrow::array::{ListArray, NullArray};
    use arrow::buffer::OffsetBuffer;
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    let batch = |id: &str, seg: ArrayRef, gaps: ArrayRef| {
        let user = RecordBatch::try_from_iter([("seg", seg), ("gaps", gaps)]).unwrap();
        with_system_columns(
            SystemColumns {
                ids: vec![id.into()],
                positions: vec![vec![0]],
                job: Some("job-1".into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap()
    };
    let empty = ListArray::try_new(
        Arc::new(Field::new("item", DataType::Null, true)),
        OffsetBuffer::new(vec![0, 0].into()),
        Arc::new(NullArray::new(0)),
        None,
    )
    .unwrap();
    t.upsert_rows(
        "y",
        vec![batch("a", Arc::new(NullArray::new(1)), Arc::new(empty))],
    )
    .await
    .unwrap();
    let ds = t.latest("y").await.unwrap().unwrap();
    assert!(
        Schema::from(ds.schema()).field_with_name("seg").is_ok(),
        "a None column is kept"
    );
    let gaps =
        ListArray::from_iter_primitive::<arrow::datatypes::Int64Type, _, _>(vec![Some(vec![
            Some(3),
            Some(4),
        ])]);
    t.upsert_rows(
        "y",
        vec![batch(
            "b",
            Arc::new(Int64Array::from(vec![7])),
            Arc::new(gaps),
        )],
    )
    .await
    .unwrap();
    let ds = t.latest("y").await.unwrap().unwrap();
    let schema = Schema::from(ds.schema());
    assert_eq!(
        schema.field_with_name("seg").unwrap().data_type(),
        &DataType::Int64
    );
    assert_eq!(
        schema.field_with_name("gaps").unwrap().data_type(),
        &DataType::List(Arc::new(Field::new("item", DataType::Int64, true)))
    );
    assert_eq!(ds.count_rows(None).await.unwrap(), 2);
    // Values of another type than the stored ones still do not unify.
    let words = Arc::new(StringArray::from(vec!["x"])) as ArrayRef;
    let gaps =
        ListArray::from_iter_primitive::<arrow::datatypes::Int64Type, _, _>(vec![Some(vec![
            Some(1),
        ])]);
    let err = t
        .upsert_rows("y", vec![batch("c", words, Arc::new(gaps))])
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("column seg has type Utf8"),
        "{err}"
    );
}

/// A job's outputs are tagged by every finish that records them: taggers racing on one
/// new tag all succeed, and a later tag moves it.
#[tokio::test]
async fn tagging_twice_or_at_once_succeeds() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    let v1 = t
        .upsert_rows("t", vec![rows(&["a"], &[1], 0)])
        .await
        .unwrap()
        .unwrap();
    let racing: Vec<_> = (0..8).map(|_| t.tag("t", "job-twice", v1)).collect();
    for r in futures::future::join_all(racing).await {
        r.unwrap();
    }
    t.tag("t", "job-twice", v1).await.unwrap();
    assert_eq!(t.tag_version("t", "job-twice").await.unwrap(), Some(v1));
    let v2 = t
        .upsert_rows("t", vec![rows(&["b"], &[2], 1)])
        .await
        .unwrap()
        .unwrap();
    t.tag("t", "job-twice", v2).await.unwrap();
    assert_eq!(t.tag_version("t", "job-twice").await.unwrap(), Some(v2));
}

#[tokio::test]
async fn upsert_cells_tags_versions() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    let v1 = t
        .upsert_rows("t", vec![rows(&["a", "b"], &[1, 2], 0)])
        .await
        .unwrap()
        .unwrap();
    t.tag("t", "job-aaa", v1).await.unwrap();
    let v2 = t
        .upsert_rows("t", vec![rows(&["b", "c"], &[20, 3], 1)])
        .await
        .unwrap()
        .unwrap();
    assert!(v2 > v1);
    let ds = t.latest("t").await.unwrap().unwrap();
    assert_eq!(
        ds.count_rows(None).await.unwrap(),
        3,
        "upsert is idempotent by _id"
    );

    let cells = RecordBatch::try_from_iter([
        (
            "_id",
            Arc::new(StringArray::from(vec!["a", "c"])) as arrow::array::ArrayRef,
        ),
        (
            "y",
            Arc::new(StringArray::from(vec!["A", "C"])) as arrow::array::ArrayRef,
        ),
    ])
    .unwrap();
    t.write_cells("t", vec![CellWrite { batch: cells }])
        .await
        .unwrap();
    let ds = t.latest("t").await.unwrap().unwrap();
    let out = t
        .scan(
            &ds,
            Some(&["_id".into(), "y".into()]),
            Some("y IS NOT NULL"),
            100,
        )
        .await
        .unwrap();
    let n: usize = out.iter().map(|b| b.num_rows()).sum();
    assert_eq!(n, 2);

    let old = t.at_tag("t", "job-aaa").await.unwrap();
    assert_eq!(old.count_rows(None).await.unwrap(), 2);
    let b = &t
        .scan(&old, Some(&["x".into()]), Some("_id = 'b'"), 10)
        .await
        .unwrap()[0];
    assert_eq!(
        b.column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        2
    );
    assert!(t.at("t", 999).await.is_err());
    assert!(t.delete("t", "_id = 'a'").await.unwrap().is_some());
    assert_eq!(
        t.latest("t")
            .await
            .unwrap()
            .unwrap()
            .count_rows(None)
            .await
            .unwrap(),
        2
    );
    let _ = b.column(0).len();
}

/// A row its job writes again unchanged at its `_pos` (a retried commit) keeps the cells
/// computed into it since, through both upsert paths; a row written by another job, or
/// with new values, does not.
#[tokio::test]
async fn a_retried_upsert_keeps_the_rows_computed_cells() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    t.upsert_rows("t", vec![rows(&["a", "b", "c", "d"], &[1, 2, 3, 4], 0)])
        .await
        .unwrap();
    let cells = RecordBatch::try_from_iter([
        (
            "_id",
            Arc::new(StringArray::from(vec!["a", "b", "c", "d"])) as ArrayRef,
        ),
        (
            "y",
            Arc::new(StringArray::from(vec!["A", "B", "C", "D"])) as ArrayRef,
        ),
    ])
    .unwrap();
    t.write_cells("t", vec![CellWrite { batch: cells }])
        .await
        .unwrap();
    t.upsert_rows("t", vec![rows(&["a"], &[1], 0)])
        .await
        .unwrap();
    let again = rows(&["b"], &[2], 1);
    let prepared = t.prepare_upsert("t", &again).await.unwrap().unwrap();
    t.commit_prepared("t", prepared).await.unwrap();
    let mut rerun = rows(&["c"], &[3], 2);
    let k = rerun.schema().index_of("_job").unwrap();
    let mut cols = rerun.columns().to_vec();
    cols[k] = Arc::new(StringArray::from(vec!["job-2"]));
    rerun = RecordBatch::try_new(rerun.schema(), cols).unwrap();
    t.upsert_rows("t", vec![rerun]).await.unwrap();
    t.upsert_rows("t", vec![rows(&["d"], &[40], 3)])
        .await
        .unwrap();
    let ds = t.latest("t").await.unwrap().unwrap();
    let out = t
        .scan(&ds, Some(&["_id".into(), "y".into()]), None, 100)
        .await
        .unwrap();
    let mut got: Vec<(String, Option<String>)> = Vec::new();
    for b in &out {
        let (ids, ys) = (
            b.column(0).as_string::<i32>(),
            b.column(1).as_string::<i32>(),
        );
        for i in 0..b.num_rows() {
            got.push((
                ids.value(i).into(),
                ys.is_valid(i).then(|| ys.value(i).into()),
            ));
        }
    }
    got.sort();
    assert_eq!(
        got,
        vec![
            ("a".into(), Some("A".into())),
            ("b".into(), Some("B".into())),
            ("c".into(), None),
            ("d".into(), None),
        ]
    );
}

/// An upsert replacing a row commits its delete and its append together: no version
/// lacks the row.
#[tokio::test]
async fn every_version_of_an_upsert_holds_the_rows_it_replaces() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    t.upsert_rows("t", vec![rows(&["a", "b"], &[1, 2], 0)])
        .await
        .unwrap();
    let before = t.latest_version("t").await.unwrap().unwrap();
    let after = t
        .upsert_rows("t", vec![rows(&["a"], &[10], 0), rows(&["c"], &[3], 2)])
        .await
        .unwrap()
        .unwrap();
    for v in before + 1..=after {
        let n = t
            .at("t", v)
            .await
            .unwrap()
            .count_rows(Some("_id = 'a'".into()))
            .await
            .unwrap();
        assert_eq!(n, 1, "version {v}");
    }
}
