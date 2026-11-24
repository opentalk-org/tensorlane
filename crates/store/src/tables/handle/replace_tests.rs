use arrow::array::{Array, ArrayRef, Int64Array, StringArray};

use super::*;
use crate::tables::columns::{SystemColumns, with_system_columns};

fn rows(ids: &[&str], vals: &[i64]) -> RecordBatch {
    let user = RecordBatch::try_from_iter([
        ("x", Arc::new(Int64Array::from(vals.to_vec())) as ArrayRef),
        (
            crate::tables::HASH_COLUMN,
            Arc::new(StringArray::from(
                vals.iter().map(|v| v.to_string()).collect::<Vec<_>>(),
            )) as ArrayRef,
        ),
    ])
    .unwrap();
    with_system_columns(
        SystemColumns {
            ids: ids.iter().map(|s| s.to_string()).collect(),
            positions: (0..ids.len() as u64).map(|i| vec![i]).collect(),
            job: Some("job-1".into()),
            parents: None,
            call: None,
        },
        &user,
    )
    .unwrap()
}

/// Rows of sources: `(rank, index)` pairs, with `_source`.
fn sourced(rows_of: &[(u64, u64)]) -> RecordBatch {
    let user = RecordBatch::try_from_iter([
        (
            "_source",
            Arc::new(StringArray::from(
                rows_of
                    .iter()
                    .map(|(r, _)| format!("s{r}"))
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
        ),
        (
            crate::tables::HASH_COLUMN,
            Arc::new(StringArray::from(
                rows_of
                    .iter()
                    .map(|(r, i)| format!("{r}:{i}"))
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
        ),
    ])
    .unwrap();
    with_system_columns(
        SystemColumns {
            ids: rows_of.iter().map(|(r, i)| format!("s{r}:{i}")).collect(),
            positions: rows_of.iter().map(|(r, i)| vec![*r, *i]).collect(),
            job: Some("job-1".into()),
            parents: None,
            call: None,
        },
        &user,
    )
    .unwrap()
}

#[tokio::test]
async fn a_source_that_grows_after_a_later_one_is_read_in_table_order() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    t.sync_rows("s", vec![sourced(&[(2, 0), (1, 0), (2, 1), (1, 1)])])
        .await
        .unwrap();
    t.sync_rows("s", vec![sourced(&[(1, 0), (1, 1), (2, 1)])])
        .await
        .unwrap();
    let v = t
        .sync_rows("s", vec![sourced(&[(2, 2), (1, 2), (1, 3)])])
        .await
        .unwrap();
    assert!(v.is_some());
    let ds = t.latest("s").await.unwrap().unwrap();
    // One fragment per source and commit: the first commit's two, then the second's.
    assert_eq!(ds.fragments().len(), 4);
    let read: Vec<RecordBatch> = t
        .scan_addressed(&ds, None, 100)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let ids: Vec<String> = read
        .iter()
        .flat_map(|b| {
            let c = b.column_by_name("_id").unwrap().as_string::<i32>().clone();
            (0..c.len()).map(move |i| c.value(i).to_string())
        })
        .collect();
    assert_eq!(
        ids,
        ["s1:0", "s1:1", "s1:2", "s1:3", "s2:0", "s2:1", "s2:2"]
    );
}

/// Rows `r<i>` at `_pos` `[i]` for each `i` of `at`, with `x` and a hash of `x + v`.
fn placed(at: &[u64], v: i64) -> RecordBatch {
    let xs: Vec<i64> = at.iter().map(|i| *i as i64).collect();
    let user = RecordBatch::try_from_iter([
        ("x", Arc::new(Int64Array::from(xs.clone())) as ArrayRef),
        (
            crate::tables::HASH_COLUMN,
            Arc::new(StringArray::from(
                xs.iter().map(|x| (x + v).to_string()).collect::<Vec<_>>(),
            )) as ArrayRef,
        ),
    ])
    .unwrap();
    with_system_columns(
        SystemColumns {
            ids: at.iter().map(|i| format!("r{i}")).collect(),
            positions: at.iter().map(|i| vec![*i]).collect(),
            job: Some("job-1".into()),
            parents: None,
            call: None,
        },
        &user,
    )
    .unwrap()
}

#[tokio::test]
async fn replaced_rows_are_read_in_table_order() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    let staging = tmp.store().join("staging");
    // Below and above the rows from which `_id` is indexed: Lance's merge joins
    // differently.
    for n in [3000, crate::tables::indexes::ID_INDEX_MIN_ROWS + 10_000] {
        let table = format!("v{n}");
        let replace = async |name: &str, b: RecordBatch| {
            let uri = staging.join(format!("{table}-{name}"));
            let staged = Tables::stage(
                uri.to_string_lossy().into_owned(),
                futures::stream::iter([b]),
            )
            .await
            .unwrap()
            .unwrap();
            let p = t.prepare_replace(&table, &staged).await.unwrap();
            t.commit_prepared(&table, p).await.unwrap();
            t.maintain_indexes(&table).await.unwrap();
        };
        // A view stages its rows in `_pos` order (`Stager`).
        let at: Vec<u64> = (0..n).collect();
        replace("1", placed(&at, 0)).await;
        // Every third row changes, and rows are added after them.
        let at: Vec<u64> = (0..n).chain(n + 2000..n + 2100).collect();
        let mut b = placed(&at, 0);
        let changed: Vec<String> = at
            .iter()
            .map(|i| {
                if i % 3 == 0 {
                    format!("{}", *i as i64 + 7)
                } else {
                    format!("{i}")
                }
            })
            .collect();
        let h = b.schema().index_of(crate::tables::HASH_COLUMN).unwrap();
        let mut columns = b.columns().to_vec();
        columns[h] = Arc::new(StringArray::from(changed));
        b = RecordBatch::try_new(b.schema(), columns).unwrap();
        replace("2", b).await;
        let ds = t.latest(&table).await.unwrap().unwrap();
        if n > crate::tables::indexes::ID_INDEX_MIN_ROWS {
            let indexes = ds.load_indices().await.unwrap();
            assert!(
                indexes
                    .iter()
                    .any(|i| i.name == crate::tables::indexes::ID_INDEX)
            );
        }
        for f in ds.get_fragments() {
            let mut sc = ds.scan();
            sc.with_fragments(vec![f.metadata().clone()]);
            sc.project(&["_pos"]).unwrap();
            let b: Vec<RecordBatch> = sc
                .try_into_stream()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            for b in &b {
                assert!(
                    crate::tables::order::sorted_by_pos(b),
                    "{table}: fragment {} out of order",
                    f.id()
                );
            }
        }
        let read = t.scan(&ds, Some(&["x".into()]), None, 512).await.unwrap();
        let xs: Vec<i64> = read
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_primitive::<arrow::datatypes::Int64Type>()
                    .values()
                    .to_vec()
            })
            .collect();
        let want: Vec<i64> = (0..n as i64)
            .chain(n as i64 + 2000..n as i64 + 2100)
            .collect();
        assert_eq!(xs, want);
    }
}

#[tokio::test]
async fn replace_and_sync_rows() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    let staging = tmp.store().join("staging");
    let replace = async |name: &str, b: RecordBatch| {
        let uri = staging.join(name).to_string_lossy().into_owned();
        let staged = Tables::stage(uri, futures::stream::iter([b]))
            .await
            .unwrap()
            .unwrap();
        let p = t.prepare_replace("v", &staged).await.unwrap();
        t.commit_prepared("v", p).await.unwrap();
    };
    replace("1", rows(&["a", "b", "c"], &[1, 2, 3])).await;
    replace("2", rows(&["b", "d"], &[2, 4])).await;
    let ds = t.latest("v").await.unwrap().unwrap();
    let mut ids: Vec<String> = t
        .scan(&ds, Some(&["_id".into()]), None, 100)
        .await
        .unwrap()
        .iter()
        .flat_map(|b| {
            let s = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
            (0..s.len())
                .map(|i| s.value(i).to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    ids.sort();
    assert_eq!(ids, vec!["b", "d"]);
    let b = t
        .scan(
            &ds,
            Some(&["_id".into(), "_pos".into()]),
            Some("_id = 'b'"),
            100,
        )
        .await
        .unwrap();
    let pos = b[0]
        .column_by_name("_pos")
        .unwrap()
        .as_list::<i32>()
        .value(0);
    assert_eq!(
        pos.as_primitive::<arrow::datatypes::Int64Type>().values(),
        &[1],
        "the unchanged row b is left alone"
    );
    // A column with no values this time keeps its stored type.
    let b = rows(&["b", "d"], &[2, 4]);
    let x = b.schema().index_of("x").unwrap();
    let mut fields = b.schema().fields().to_vec();
    fields[x] = Arc::new(Field::new("x", DataType::Null, true));
    let mut columns = b.columns().to_vec();
    columns[x] = arrow::array::new_null_array(&DataType::Null, 2);
    replace(
        "3",
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap(),
    )
    .await;
    let ds = t.latest("v").await.unwrap().unwrap();
    assert_eq!(ds.schema().field("x").unwrap().data_type(), DataType::Int64);
    t.delete("v", "true").await.unwrap();
    let ds = t.latest("v").await.unwrap().unwrap();
    assert_eq!(ds.count_rows(None).await.unwrap(), 0);
    t.sync_rows("v", vec![rows(&["a"], &[1])]).await.unwrap();
    assert_eq!(
        t.sync_rows("v", vec![rows(&["a"], &[1])]).await.unwrap(),
        None,
        "an unchanged row is not rewritten"
    );
    assert!(
        t.sync_rows("v", vec![rows(&["a"], &[2])])
            .await
            .unwrap()
            .is_some()
    );
    // Writes of the same `_id` joined into one call: the last one is the row.
    t.sync_rows("v", vec![rows(&["a", "b"], &[3, 4]), rows(&["a"], &[5])])
        .await
        .unwrap();
    let ds = t.latest("v").await.unwrap().unwrap();
    assert_eq!(ds.count_rows(None).await.unwrap(), 2);
    let a = t
        .scan(&ds, Some(&["x".into()]), Some("_id = 'a'"), 100)
        .await
        .unwrap();
    assert_eq!(
        a[0].column(0)
            .as_primitive::<arrow::datatypes::Int64Type>()
            .values(),
        &[5]
    );
}
