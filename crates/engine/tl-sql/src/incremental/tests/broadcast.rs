//! A tiny right side of `CROSS JOIN` is a broadcast. Changed left ranges are
//! recomputed, everything else replays, and every result equals the plain plan.
use super::*;
use crate::{PartitionCache, View};
use arrow_array::{ArrayRef, Int64Array, StringArray};
use datafusion::arrow::util::display::array_value_to_string;
use std::sync::{
    Mutex,
    atomic::{AtomicU64, Ordering},
};
use tl_core::Hash;
use tl_graph::{Field, TypeSpec};

const ROW_LOCAL: &str =
    r#"SELECT a.id, a.text, b.seed FROM "$in0" a CROSS JOIN "$in1" b WHERE a.id % 3 <> 0 OR b.seed = 17"#;

fn spec(query: &str) -> SqlSpec {
    // The compiler marks every CROSS JOIN global, so it is not incremental.
    SqlSpec {
        query: query.into(),
        incremental: false,
        volatile: false,
        mask: false,
        computed_filter: false,
        aligned: false,
        columns: vec![vec!["id".into(), "text".into()], vec!["seed".into()]],
        system_inputs: Default::default(),
        provenance: Default::default(),
    }
}

fn fields() -> Vec<Schema> {
    vec![
        vec![Field::new("id", TypeSpec::Int), Field::new("text", TypeSpec::Str)],
        vec![Field::new("seed", TypeSpec::Int)],
    ]
}

fn text(id: i64, width: usize) -> String {
    format!("prompt {id} {}", "x".repeat(width))
}

fn left(ids: &[i64], width: usize) -> RecordBatch {
    RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef),
        ("text", Arc::new(StringArray::from_iter_values(ids.iter().map(|&i| text(i, width)))) as ArrayRef),
    ])
    .unwrap()
}

fn seeds(values: &[i64]) -> RecordBatch {
    RecordBatch::try_from_iter([("seed", Arc::new(Int64Array::from(values.to_vec())) as ArrayRef)]).unwrap()
}

/// Rows of the result in output order, rendered column by column.
async fn run(
    sql: &DataFusion,
    query: &str,
    left: &[RecordBatch],
    right: &[RecordBatch],
) -> Result<Vec<String>> {
    let [l, r] = fields().try_into().unwrap();
    // The view outlives this call's borrows, so its input streams own their pages.
    let (left, right) = (left.to_vec(), right.to_vec());
    let inputs = vec![
        (l, stream::iter(left.into_iter().map(Ok)).boxed()),
        (r, stream::iter(right.into_iter().map(Ok)).boxed()),
    ];
    let pages: Vec<RecordBatch> = sql.view(&spec(query), inputs)?.try_collect().await?;
    let mut rows = Vec::new();
    for page in pages {
        for row in 0..page.num_rows() {
            let cells = page.columns().iter().map(|c| array_value_to_string(c, row));
            rows.push(cells.collect::<std::result::Result<Vec<_>, _>>().map_err(runtime)?.join("|"));
        }
    }
    Ok(rows)
}

/// The defined order: every left row in order, against every broadcast row in order.
fn expected(ids: &[i64], width: usize, seeds: &[i64]) -> Vec<String> {
    let mut rows = Vec::new();
    for id in ids {
        for seed in seeds {
            if id % 3 != 0 || *seed == 17 {
                rows.push(format!("{id}|{}|{seed}", text(*id, width)));
            }
        }
    }
    rows
}

fn plain() -> DataFusion {
    DataFusion::new(256 << 20, 4).unwrap()
}

/// A process-local stand-in for the worker disk cache. It outlives evictions
/// from the shared in-memory index and checks the 1 MiB entry bound.
fn cached(scope: &str, reused: &Arc<AtomicU64>) -> DataFusion {
    let store = Arc::new(Mutex::new(Map::<Hash, Vec<RecordBatch>>::new()));
    let disk: PartitionCache = Arc::new(move |key, pages: Option<Vec<RecordBatch>>| {
        let mut store = store.lock().unwrap();
        let found = match pages {
            Some(pages) => {
                let bytes = pages.iter().map(RecordBatch::get_array_memory_size).sum::<usize>();
                assert!(bytes <= 1 << 20, "range output of {bytes} bytes exceeds a disk entry");
                store.insert(key, pages);
                None
            }
            None => store.get(&key).cloned(),
        };
        Box::pin(async move { found })
    });
    plain().with_key_partitions(tl_core::digest("broadcast-test", [scope]), reused.clone(), Some(disk))
}

fn pages(ids: &[i64], width: usize) -> Vec<RecordBatch> {
    ids.chunks(300).map(|ids| left(ids, width)).collect()
}

#[test]
fn content_defined_ranges_are_bounded_and_local() {
    let ranges_of = |ids: &[i64]| -> Vec<Vec<i64>> {
        let parts = ranges(&left(ids, 4), 3, 64).unwrap();
        assert!(parts.iter().all(|p| p.sides[1] == [0, 1, 2]));
        parts.into_iter().map(|p| p.sides[0].iter().map(|&r| ids[r as usize]).collect()).collect()
    };
    let mut ids = (0..2000).collect::<Vec<_>>();
    let before = ranges_of(&ids);
    assert!((16..KEYS).contains(&before.len()), "{} ranges", before.len());
    assert_eq!(before.concat(), ids, "ranges cover the left side in order");
    ids.insert(1000, 50_000);
    let after = ranges_of(&ids);
    let changed = after.iter().filter(|r| !before.contains(r)).count();
    assert!((1..=2).contains(&changed), "{changed} ranges changed");
}

#[tokio::test]
async fn plain_cross_join_order_is_left_by_one_broadcast_page() -> Result<()> {
    let ids = (0..700).collect::<Vec<_>>();
    let sql = plain();
    let rows = run(&sql, ROW_LOCAL, &pages(&ids, 4), &[seeds(&[5, 17, 9])]).await?;
    assert_eq!(rows, expected(&ids, 4, &[5, 17, 9]));
    // With two broadcast pages DataFusion is page-major, so the accelerator
    // must require one page to stay identical to the plain plan.
    let split = run(&sql, ROW_LOCAL, &pages(&ids, 4), &[seeds(&[5, 17]), seeds(&[9])]).await?;
    assert_ne!(split, expected(&ids, 4, &[5, 17, 9]));
    Ok(())
}

/// A named edit of the left key column.
type Edit = (&'static str, fn(&mut Vec<i64>));

#[tokio::test]
async fn broadcast_ranges_recompute_only_changed_left_rows() -> Result<()> {
    let reused = Arc::new(AtomicU64::new(0));
    let sql = cached("ranges", &reused);
    let (width, broadcast) = (500, [5i64, 17, 9]);
    let mut ids = (0..2000).collect::<Vec<_>>();
    let check = |ids: &[i64], seeds: &[i64], rows: Vec<String>| -> u64 {
        assert_eq!(rows, expected(ids, width, seeds));
        let recomputed = rows.len() as u64 - reused.swap(0, Ordering::Relaxed);
        eprintln!("rows={} recomputed={recomputed}", rows.len());
        recomputed
    };
    let page = |values: &[i64]| [seeds(values)];
    let total = expected(&ids, width, &broadcast).len() as u64;
    let rows = run(&sql, ROW_LOCAL, &pages(&ids, width), &page(&broadcast)).await?;
    assert_eq!(check(&ids, &broadcast, rows), total);
    // A different page layout of the same rows replays every range.
    let relaid = ids.chunks(77).map(|ids| left(ids, width)).collect::<Vec<_>>();
    assert_eq!(check(&ids, &broadcast, run(&sql, ROW_LOCAL, &relaid, &page(&broadcast)).await?), 0);

    let edits: [Edit; 3] = [
        ("insert", |ids| ids.insert(1000, 50_000)),
        ("update", |ids| ids[1500] = 70_001),
        ("delete", |ids| {
            ids.remove(300);
        }),
    ];
    for (name, edit) in edits {
        edit(&mut ids);
        let rows = run(&sql, ROW_LOCAL, &pages(&ids, width), &page(&broadcast)).await?;
        let recomputed = check(&ids, &broadcast, rows);
        // At most two ranges of at most 128 left rows (twice the 64-row
        // level chosen for 1.5 KiB product rows), each against three seeds.
        assert!(recomputed > 0 && recomputed <= 2 * 128 * 3, "{name} recomputed {recomputed} of {total}");
    }

    // Any broadcast change misses every range: a correct full recompute.
    for changed in [&[5i64, 17, 9, 11][..], &[17, 5, 9, 11], &[]] {
        let rows = run(&sql, ROW_LOCAL, &pages(&ids, width), &page(changed)).await?;
        assert_eq!(check(&ids, changed, rows.clone()), rows.len() as u64);
    }
    let rows = run(&sql, ROW_LOCAL, &[], &page(&broadcast)).await?;
    assert_eq!(check(&[], &broadcast, rows), 0);
    Ok(())
}

/// Each shape must equal the plain plan and never replay on a second run.
async fn falls_back(scope: &str, query: &str, left: &[RecordBatch], right: &[RecordBatch]) -> Result<()> {
    let reused = Arc::new(AtomicU64::new(0));
    let sql = cached(scope, &reused);
    let fresh = run(&plain(), query, left, right).await?;
    assert!(!fresh.is_empty(), "{scope}");
    // The plain plan defines no order for some of these shapes (a hash join
    // probes repartitioned pages), so compare multisets.
    let sorted = |mut rows: Vec<String>| {
        rows.sort();
        rows
    };
    for _ in 0..2 {
        assert_eq!(sorted(run(&sql, query, left, right).await?), sorted(fresh.clone()), "{scope}");
    }
    assert_eq!(reused.load(Ordering::Relaxed), 0, "{scope} replayed");
    Ok(())
}

#[tokio::test]
async fn broadcast_outside_the_bound_or_shape_evaluates_the_full_snapshot() -> Result<()> {
    let small = pages(&(0..500).collect::<Vec<_>>(), 4);
    let three = [seeds(&[5, 17, 9])];
    let many = (0..4097).collect::<Vec<_>>();
    falls_back("rows", ROW_LOCAL, &small, &[seeds(&many)]).await?;
    falls_back("pages", ROW_LOCAL, &small, &[seeds(&[5, 17]), seeds(&[9])]).await?;
    // About 1 MiB of left rows times ten seeds exceeds the retained output.
    let wide = pages(&(0..1000).collect::<Vec<_>>(), 1000);
    falls_back("product", ROW_LOCAL, &wide, &[seeds(&(0..10).collect::<Vec<_>>())]).await?;
    // The optimizer turns a cross-side equality into a hash join.
    let equi = r#"SELECT a.id, b.seed FROM "$in0" a CROSS JOIN "$in1" b WHERE a.id = b.seed"#;
    falls_back("equi", equi, &small, &three).await?;
    let ordered = r#"SELECT a.id, b.seed FROM "$in0" a CROSS JOIN "$in1" b ORDER BY b.seed, a.id"#;
    falls_back("order", ordered, &small, &three).await?;
    let total = r#"SELECT count(*) AS n FROM "$in0" a CROSS JOIN "$in1" b"#;
    falls_back("aggregate", total, &small, &three).await?;
    Ok(())
}
