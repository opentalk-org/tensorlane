//! Key-partition reuse: pure functions, carried non-key types, stable
//! string buckets and bounded LRU eviction.
use super::{buckets, keys, lru::Lru};
use crate::{DataFusion, View};
use arrow_array::{
    Array, ArrayRef, Float64Array, Int64Array, ListArray, RecordBatch, StringArray, types::Int64Type,
};
use datafusion::{arrow::compute::concat_batches, logical_expr::Volatility};
use futures::{FutureExt, TryStreamExt, stream};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};
use tl_core::{Hash, Map, Result};
use tl_graph::{Field, Schema, SqlSpec, TypeSpec};

fn spec(query: &str, columns: &[&str]) -> SqlSpec {
    SqlSpec {
        query: query.into(),
        incremental: true,
        computed_filter: false,
        mask: false,
        aligned: false,
        columns: vec![columns.iter().map(|c| c.to_string()).collect()],
        volatile: false,
        provenance: Default::default(),
        system_inputs: Default::default(),
    }
}

#[test]
fn pure_functions_are_registered_and_immutable() -> Result<()> {
    let state = DataFusion::new(1 << 20, 1)?.state();
    let functions = state.scalar_functions();
    let wrong = keys::PURE
        .iter()
        .filter(|name| {
            functions.get(**name).is_none_or(|f| f.signature().volatility != Volatility::Immutable)
        })
        .collect::<Vec<_>>();
    assert!(wrong.is_empty(), "unregistered or not immutable: {wrong:?}");
    Ok(())
}

#[test]
fn observes_runtime_covers_datafusion_non_immutable_functions() -> Result<()> {
    let state = DataFusion::new(1 << 20, 1)?.state();
    let uncovered: Vec<_> = state
        .scalar_functions()
        .iter()
        .filter(|(name, f)| {
            f.signature().volatility != Volatility::Immutable && !SqlSpec::observes_runtime(name)
        })
        .map(|(name, f)| (name.as_str(), f.signature().volatility))
        .collect();
    assert!(
        uncovered.is_empty(),
        "DataFusion non-immutable functions missing from observes_runtime: {uncovered:?}"
    );
    Ok(())
}

#[test]
fn volatile_functions_still_disable_key_partitions() -> Result<()> {
    let base = r#"SELECT k, ROUND(SUM(f), 2) AS r, COALESCE(MAX(LOWER(s)), 'x') AS m{} FROM "$in0" GROUP BY k ORDER BY k"#;
    let columns = ["k", "s", "f"];
    assert!(keys::parse(&spec(&base.replace("{}", ""), &columns))?.is_some());
    assert!(
        keys::parse(&spec(&base.replace("{}", ", MAX(s) LIKE 'a%' AND ABS(1) = 1 AS b"), &columns))?
            .is_some()
    );
    for volatile in [", random() AS v", ", now() AS v", ", MAX(f) + random() AS v"] {
        // The flag is off, so only the visitor's whitelist can reject it.
        assert!(keys::parse(&spec(&base.replace("{}", volatile), &columns))?.is_none(), "{volatile}");
    }
    Ok(())
}

#[test]
fn an_output_column_that_takes_the_name_of_the_key_disables_partitions() -> Result<()> {
    // Regression: `REPLACE` was missed, so partitions joined in input order.
    for (projection, partitioned) in [
        ("*", true),
        ("* REPLACE (-v AS v)", true),
        ("* EXCLUDE (v)", true),
        ("* REPLACE (-k AS k)", false),
        ("t.* REPLACE (-k AS K)", false),
        ("-k AS K, v", false),
    ] {
        let query = format!(
            r#"SELECT {projection}, SUM(v) OVER (PARTITION BY k) AS total FROM "$in0" AS t ORDER BY k, v"#
        );
        assert_eq!(keys::parse(&spec(&query, &["k", "v"]))?.is_some(), partitioned, "{projection}");
    }
    Ok(())
}

fn fields() -> Schema {
    vec![
        Field::new("k", TypeSpec::Str),
        Field::new("s", TypeSpec::Str),
        Field::new("f", TypeSpec::Float),
        Field::new("l", TypeSpec::List(Box::new(TypeSpec::Int))),
    ]
}

/// Keys with every possible first byte, so the old prefix ladder collapsed
/// them all into one bucket.
fn source(rows: &[(String, f64)]) -> Result<RecordBatch> {
    let schema = crate::arrow_schema(&fields())?;
    let arrow_schema::DataType::List(item) = schema.field(3).data_type() else { panic!("list column") };
    let lists = ListArray::from_iter_primitive::<Int64Type, _, _>(
        (0..rows.len()).map(|i| Some((0..(i % 3) as i64).map(Some).collect::<Vec<_>>())),
    );
    let (_, offsets, values, nulls) = lists.into_parts();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0.clone()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0.to_uppercase()))),
        Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.1))),
        Arc::new(ListArray::try_new(item.clone(), offsets, values, nulls).unwrap()),
    ];
    Ok(RecordBatch::try_new(schema, columns).unwrap())
}

fn rows(distinct: usize) -> Vec<(String, f64)> {
    let mut state = 0x1234_5678u64;
    let mut next = move || {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        state >> 33
    };
    // 94 printable first bytes: more than 64, unlike hex or UUID text.
    let mut key = || format!("{}{:08x}", char::from(b'!' + (next() % 94) as u8), next());
    let keys = (0..distinct).map(|_| key()).collect::<Vec<_>>();
    let mut out = Vec::new();
    for (i, key) in keys.iter().enumerate() {
        // Non-associative values: their sum depends on accumulation order.
        for f in [1e16, 1.0 + i as f64 * 0.1, -1e16, 0.3] {
            out.push((key.clone(), f));
        }
    }
    out
}

struct Disk {
    store: Arc<Mutex<Map<Hash, Vec<RecordBatch>>>>,
    writes: Arc<AtomicU64>,
}

impl Disk {
    fn cache(&self) -> crate::PartitionCache {
        let (store, writes) = (self.store.clone(), self.writes.clone());
        Arc::new(move |key, pages| {
            let mut store = store.lock().unwrap();
            let found = match pages {
                Some(pages) => {
                    writes.fetch_add(1, Ordering::Relaxed);
                    store.insert(key, pages);
                    None
                }
                None => store.get(&key).cloned(),
            };
            async move { found }.boxed()
        })
    }
}

async fn run(db: &DataFusion, query: &str, input: &RecordBatch) -> Result<RecordBatch> {
    let spec = spec(query, &["k", "s", "f", "l"]);
    let pages = db.view(&spec, vec![(fields(), stream::iter([Ok(input.clone())]))])?;
    let schema = pages.schema().clone();
    let batches = pages.try_collect::<Vec<_>>().await?;
    Ok(concat_batches(&schema, &batches).unwrap())
}

/// Returns (replayed buckets, reused rows) for one incremental run that must
/// equal a fresh, unpartitioned query.
async fn compare(
    db: &DataFusion,
    disk: &Disk,
    reused: &AtomicU64,
    query: &str,
    input: &RecordBatch,
) -> Result<(u64, u64)> {
    let (writes, hits) = (disk.writes.load(Ordering::Relaxed), reused.load(Ordering::Relaxed));
    let incremental = run(db, query, input).await?;
    let fresh = run(&DataFusion::new(64 << 20, 1)?, query, input).await?;
    assert_eq!(incremental, fresh, "{query}");
    Ok((disk.writes.load(Ordering::Relaxed) - writes, reused.load(Ordering::Relaxed) - hits))
}

fn engine(scope: &str) -> Result<(DataFusion, Disk, Arc<AtomicU64>)> {
    let disk = Disk { store: Default::default(), writes: Default::default() };
    let reused = Arc::new(AtomicU64::new(0));
    let db =
        DataFusion::new(64 << 20, 1)?.with_key_partitions(scope.into(), reused.clone(), Some(disk.cache()));
    Ok((db, disk, reused))
}

#[tokio::test]
async fn string_keys_keep_bounded_buckets_and_replay_only_changes() -> Result<()> {
    let queries = [
        r#"SELECT k, SUM(f) AS raw, ROUND(SUM(f), 3) AS r, COALESCE(MAX(LOWER(s)), 'x') AS m, COUNT(*) AS c, MAX(cardinality(l)) AS n FROM "$in0" GROUP BY k ORDER BY k"#,
        r#"SELECT k, f, l, UPPER(k) AS u, ROW_NUMBER() OVER (PARTITION BY k ORDER BY f) AS n FROM "$in0" ORDER BY k, n"#,
    ];
    for (i, query) in queries.iter().enumerate() {
        let (db, disk, reused) = engine(&format!("incremental-buckets-test-{i}"))?;
        let mut data = rows(1000);
        let first = compare(&db, &disk, &reused, query, &source(&data)?).await?;
        assert!((48..=64).contains(&first.0), "{query}: {} buckets", first.0);
        assert_eq!(first.1, 0);
        let unchanged = compare(&db, &disk, &reused, query, &source(&data)?).await?;
        assert_eq!(unchanged.0, 0, "{query}: unchanged input replayed");
        // One changed value and one new key replay at most a few ranges.
        data[17].1 = 42.5;
        data.push(("zz-new-key".into(), 7.0));
        let changed = compare(&db, &disk, &reused, query, &source(&data)?).await?;
        assert!((1..=4).contains(&changed.0), "{query}: replayed {} buckets", changed.0);
        eprintln!("{query}\n  first={first:?} unchanged={unchanged:?} changed={changed:?}");
    }
    Ok(())
}

#[test]
fn split_bounds_large_first_byte_domains() -> Result<()> {
    let batch = source(&rows(5000))?;
    let keys = keys::Keys { columns: vec![0], descending: false, nulls_first: None };
    let column = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
    let first = column.iter().map(|v| v.unwrap().as_bytes()[0]).collect::<std::collections::BTreeSet<_>>();
    assert!(first.len() > 64, "only {} first bytes", first.len());
    let parts = buckets::split(std::slice::from_ref(&batch), &keys, 64)?;
    let sizes = parts.iter().map(|p| p.sides[0].len()).collect::<Vec<_>>();
    assert!(parts.len() <= 64 && parts.len() >= 48, "{} buckets", parts.len());
    assert!(*sizes.iter().max().unwrap() < batch.num_rows() / 8, "degenerate bucket sizes {sizes:?}");
    // Ranges are contiguous in key order and rows keep encounter order.
    let mut last = "";
    for part in &parts {
        assert!(part.sides[0].windows(2).all(|w| w[0] < w[1]));
        let values = part.sides[0].iter().map(|&r| column.value(r as usize)).collect::<Vec<_>>();
        assert!(values.iter().all(|v| *v > last || last.is_empty()));
        last = values.iter().max().unwrap();
    }
    Ok(())
}

#[test]
fn split_bounds_random_uuid_bytes() -> Result<()> {
    let mut state = 7u64;
    let uuids = (0..5000)
        .map(|_| {
            (0..2)
                .flat_map(|_| {
                    state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                    state.to_le_bytes()
                })
                .collect::<Vec<u8>>()
        })
        .collect::<Vec<_>>();
    let column = arrow_array::BinaryArray::from_iter_values(&uuids);
    let batch = RecordBatch::try_from_iter([("k", Arc::new(column) as ArrayRef)]).unwrap();
    assert!(uuids.iter().map(|u| u[0]).collect::<std::collections::BTreeSet<_>>().len() > 64);
    let keys = keys::Keys { columns: vec![0], descending: false, nulls_first: None };
    let parts = buckets::split(std::slice::from_ref(&batch), &keys, 64)?;
    let largest = parts.iter().map(|p| p.sides[0].len()).max().unwrap();
    assert!(
        (48..=64).contains(&parts.len()) && largest < uuids.len() / 8,
        "{} buckets, largest {largest}",
        parts.len()
    );
    Ok(())
}

#[test]
fn lru_evicts_oldest_entries_without_a_wipe() {
    let page = |n: i64| {
        RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from(vec![n; 4])) as ArrayRef)]).unwrap()
    };
    let one = Lru::weigh(&[page(0)]);
    let mut cache = Lru::new(one * 3, 3);
    for key in ["a", "b", "c"] {
        cache.insert(key.into(), vec![page(1)]);
    }
    assert!(cache.get(&"a".into()).is_some());
    cache.insert("d".into(), vec![page(2)]);
    assert_eq!(cache.keys(), ["c", "a", "d"]);
    // Two pages need two slots by weight: evict the two oldest only.
    cache.insert("e".into(), vec![page(3), page(4)]);
    assert_eq!(cache.keys(), ["d", "e"]);
    // An entry over the whole bound is not retained and evicts nothing.
    cache.insert("f".into(), vec![page(5), page(6), page(7), page(8)]);
    assert_eq!(cache.keys(), ["d", "e"]);
    // Replacing a key does not double count its weight.
    cache.insert("d".into(), vec![page(9)]);
    assert_eq!(cache.keys(), ["e", "d"]);
    assert!(cache.get(&"b".into()).is_none());
}
