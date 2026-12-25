//! RIGHT and FULL OUTER equijoins replay only touched key partitions and
//! always equal a fresh evaluation of the whole query.
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::compute::concat_batches;
use futures::{FutureExt, TryStreamExt, stream};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tl_core::{Hash, Map, Result};
use tl_graph::{Field, Schema, SqlSpec, TypeSpec};
use tl_sql::{DataFusion, PartitionCache, View};

type Row = (Option<i64>, i64, &'static str);

fn fields(nullable: bool) -> Schema {
    let key = if nullable { TypeSpec::Nullable(Box::new(TypeSpec::Int)) } else { TypeSpec::Int };
    vec![Field::new("k", key), Field::new("v", TypeSpec::Int), Field::new("tag", TypeSpec::Str)]
}

fn batch(rows: &[Row]) -> RecordBatch {
    RecordBatch::try_from_iter([
        ("k", Arc::new(rows.iter().map(|r| r.0).collect::<Int64Array>()) as ArrayRef),
        ("v", Arc::new(rows.iter().map(|r| Some(r.1)).collect::<Int64Array>())),
        ("tag", Arc::new(rows.iter().map(|r| Some(r.2)).collect::<StringArray>())),
    ])
    .unwrap()
}

fn spec(query: &str) -> SqlSpec {
    let columns = vec!["k".to_owned(), "v".to_owned(), "tag".to_owned()];
    SqlSpec {
        query: query.into(),
        incremental: true,
        computed_filter: false,
        mask: false,
        aligned: false,
        columns: vec![columns.clone(), columns],
        volatile: false,
        provenance: Default::default(),
        system_inputs: Default::default(),
    }
}

/// A partition-replaying engine whose disposable cache records every
/// recomputed key partition it stores.
struct Probe {
    engine: DataFusion,
    reused: Arc<AtomicU64>,
    stored: Arc<AtomicUsize>,
}

fn probe(scope: &str) -> Probe {
    let reused = Arc::new(AtomicU64::new(0));
    let stored = Arc::new(AtomicUsize::new(0));
    let pages = Arc::new(Mutex::new(Map::<Hash, Vec<RecordBatch>>::new()));
    let counter = stored.clone();
    let disk: PartitionCache = Arc::new(move |key, put| {
        let mut pages = pages.lock().unwrap();
        let found = match put {
            Some(output) => {
                counter.fetch_add(1, Ordering::SeqCst);
                pages.insert(key, output);
                None
            }
            None => pages.get(&key).cloned(),
        };
        async move { found }.boxed()
    });
    let scope = tl_core::digest("outer-join-test", [scope.as_bytes()]);
    let engine = DataFusion::new(64 << 20, 2).unwrap().with_key_partitions(scope, reused.clone(), Some(disk));
    Probe { engine, reused, stored }
}

async fn evaluate(
    engine: &DataFusion,
    spec: &SqlSpec,
    nullable: bool,
    sides: [&[Row]; 2],
) -> Result<RecordBatch> {
    // Several pages per side, including an empty one.
    let inputs = sides.map(|rows| {
        let all = batch(rows);
        let half = all.num_rows() / 2;
        let pages = [all.slice(0, half), all.slice(half, 0), all.slice(half, all.num_rows() - half)];
        (fields(nullable), stream::iter(pages.map(Ok)))
    });
    let rows = engine.view(spec, inputs.into())?;
    let schema = rows.schema().clone();
    let pages = rows.try_collect::<Vec<_>>().await?;
    Ok(concat_batches(&schema, &pages).unwrap())
}

impl Probe {
    /// Returns (recomputed partitions, reused rows) for this evaluation.
    async fn check(&self, spec: &SqlSpec, nullable: bool, sides: [&[Row]; 2]) -> Result<(usize, u64)> {
        let (stored, reused) = (self.stored.load(Ordering::SeqCst), self.reused.load(Ordering::SeqCst));
        let actual = evaluate(&self.engine, spec, nullable, sides).await?;
        let fresh = evaluate(&DataFusion::new(64 << 20, 2)?, spec, nullable, sides).await?;
        assert_eq!(actual, fresh, "{}", spec.query);
        Ok((self.stored.load(Ordering::SeqCst) - stored, self.reused.load(Ordering::SeqCst) - reused))
    }
}

/// The shared binder cuts contiguous key ranges whose boundaries are chosen
/// by a stable key hash, so one changed key can move one boundary and replay
/// a neighbouring range too. Anything beyond that is a whole-input replay.
fn touched(recomputed: usize, changed: usize, total: usize) {
    assert!(
        (1..=2 * changed).contains(&recomputed) && recomputed < total,
        "{recomputed} of {total} partitions replayed for {changed} changed keys"
    );
}

const FULL: &str = r#"SELECT COALESCE(l.k, r.k) AS key, l.tag AS lt, r.tag AS rt, l.v + r.v AS total
    FROM "$in0" l FULL OUTER JOIN "$in1" r ON l.k = r.k AND r.v > 6
    ORDER BY key NULLS LAST, lt NULLS LAST, rt NULLS LAST"#;

#[tokio::test]
async fn full_outer_join_replays_only_touched_partitions() -> Result<()> {
    let p = probe("full");
    let q = spec(FULL);
    let mut left: Vec<Row> =
        vec![(Some(1), 7, "a1"), (Some(2), 8, "a2"), (Some(2), 9, "a3"), (None, 1, "an"), (Some(4), 1, "a4")];
    let mut right: Vec<Row> = vec![
        (Some(1), 8, "b1"),
        (Some(2), 7, "b2"),
        (Some(2), 10, "b3"),
        (None, 5, "bn"),
        (Some(3), 9, "b3x"),
        (Some(4), 2, "b4"),
    ];
    // Keys 1, 2, 3, 4 and null fill every partition on the first run.
    let (total, reused) = p.check(&q, true, [&left, &right]).await?;
    assert!(total >= 2 && reused == 0, "{total} partitions, {reused} reused rows");
    // Unchanged inputs reuse every output row.
    let rows = evaluate(&p.engine, &q, true, [&left, &right]).await?.num_rows() as u64;
    assert_eq!(rows, 10, "duplicates on both sides of key 2 yield four matches");
    assert_eq!(p.check(&q, true, [&left, &right]).await?, (0, rows));
    // The first qualifying match replaces the unmatched left row of key 4.
    right.push((Some(4), 7, "b4q"));
    touched(p.check(&q, true, [&left, &right]).await?.0, 1, total);
    // The last deletion restores it; the old partition output is reused.
    right.pop();
    assert_eq!(p.check(&q, true, [&left, &right]).await?.0, 0);
    // Deleting the only right row of key 1 leaves its left row unmatched,
    // and restoring it matches again.
    let b1 = right.remove(0);
    touched(p.check(&q, true, [&left, &right]).await?.0, 1, total);
    right.insert(0, b1);
    assert_eq!(p.check(&q, true, [&left, &right]).await?.0, 0);
    // Moving a left row from key 2 to key 3 touches exactly both partitions.
    left[1].0 = Some(3);
    touched(p.check(&q, true, [&left, &right]).await?.0, 2, total);
    // Another duplicate on key 3 and a second null key on the right: each
    // null-key row stays unmatched and appears exactly once.
    left.push((Some(3), 8, "a5"));
    right.push((None, 6, "bn2"));
    touched(p.check(&q, true, [&left, &right]).await?.0, 2, total);
    let out = evaluate(&p.engine, &q, true, [&left, &right]).await?;
    let keys = out.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(keys.null_count(), 3, "an, bn and bn2 each once");
    // Deleting every left row turns the remaining right rows unmatched.
    let none: Vec<Row> = Vec::new();
    assert!(p.check(&q, true, [&none, &right]).await?.0 >= 1);
    Ok(())
}

#[tokio::test]
async fn right_join_orders_by_right_key_with_nulls_first_descending() -> Result<()> {
    let p = probe("right");
    for query in [
        r#"SELECT r.k, r.tag AS rt, l.tag AS lt FROM "$in0" l RIGHT JOIN "$in1" r ON r.k = l.k
           ORDER BY r.k DESC NULLS FIRST, rt, lt NULLS FIRST"#,
        r#"SELECT COALESCE(r.k, l.k) AS key, r.tag AS rt, l.tag AS lt FROM "$in0" AS l
           RIGHT OUTER JOIN "$in1" AS r ON l.k = r.k AND l.v < 5 ORDER BY key DESC NULLS LAST, rt, lt"#,
    ] {
        let q = spec(query);
        let mut left: Vec<Row> = vec![
            (Some(1), 1, "a1"),
            (Some(1), 2, "a2"),
            (Some(2), 9, "a3"),
            (None, 1, "an"),
            (Some(5), 9, "a5"),
        ];
        let right: Vec<Row> =
            vec![(Some(1), 0, "b1"), (Some(2), 0, "b2"), (None, 0, "bn"), (Some(5), 0, "b5")];
        let total = p.check(&q, true, [&left, &right]).await?.0;
        assert!(total >= 2, "{total}");
        // Unmatched left rows never appear: a left insert on a new key replays
        // only the range around it, and adds no output rows.
        left.push((Some(7), 1, "a7"));
        touched(p.check(&q, true, [&left, &right]).await?.0, 1, total);
        // In the second query the new key-2 match fails its residual, so b2
        // keeps a single match there.
        left.push((Some(2), 9, "a8"));
        touched(p.check(&q, true, [&left, &right]).await?.0, 1, total);
    }
    Ok(())
}

#[tokio::test]
async fn reconciliation_diff_on_text_keys_is_incremental() -> Result<()> {
    let p = probe("diff");
    let q = spec(
        r#"SELECT COALESCE(previous.tag, revision.tag) AS document, previous.tag IS NULL AS added
           FROM "$in0" previous FULL OUTER JOIN "$in1" revision ON previous.tag = revision.tag
           WHERE previous.tag IS NULL OR revision.tag IS NULL ORDER BY document"#,
    );
    let old: Vec<Row> = vec![(Some(0), 0, "echo"), (Some(0), 0, "sun")];
    let mut new: Vec<Row> = vec![(Some(0), 0, "echo"), (Some(0), 0, "storm")];
    let total = p.check(&q, false, [&old, &new]).await?.0;
    assert!(total >= 2, "{total}");
    new.push((Some(0), 0, "sun"));
    touched(p.check(&q, false, [&old, &new]).await?.0, 1, total);
    Ok(())
}

#[tokio::test]
async fn unproven_outer_join_orders_use_the_full_plan() -> Result<()> {
    let left: Vec<Row> = vec![(Some(1), 1, "a1"), (Some(2), 2, "a2")];
    let right: Vec<Row> = vec![(Some(2), 1, "b2"), (Some(3), 2, "b3")];
    for (i, query) in [
        // A padded left key sorts unmatched right rows as NULL.
        r#"SELECT l.k, r.tag FROM "$in0" l FULL JOIN "$in1" r ON l.k = r.k ORDER BY l.k, r.tag"#,
        r#"SELECT l.k, r.tag FROM "$in0" l RIGHT JOIN "$in1" r ON l.k = r.k ORDER BY l.k, r.tag"#,
        // COALESCE over a non-key column, a non-equality and USING.
        r#"SELECT COALESCE(l.v, r.k) AS x FROM "$in0" l FULL JOIN "$in1" r ON l.k = r.k ORDER BY x"#,
        r#"SELECT COALESCE(l.k, r.k) AS x FROM "$in0" l FULL JOIN "$in1" r ON l.k <= r.k ORDER BY x"#,
        r#"SELECT COALESCE(l.k, r.k) AS x FROM "$in0" l FULL JOIN "$in1" r USING (k) ORDER BY x"#,
        // An alias that shadows an input column name.
        r#"SELECT COALESCE(l.k, r.k) AS v FROM "$in0" l FULL JOIN "$in1" r ON l.k = r.k ORDER BY v"#,
        // Aggregation and an OR condition are not partition-local proofs.
        r#"SELECT COALESCE(l.k, r.k) AS x, count(*) AS n FROM "$in0" l FULL JOIN "$in1" r ON l.k = r.k
           GROUP BY COALESCE(l.k, r.k) ORDER BY x"#,
        r#"SELECT COALESCE(l.k, r.k) AS x FROM "$in0" l FULL JOIN "$in1" r ON l.k = r.k OR l.v = r.v
           ORDER BY x"#,
    ]
    .into_iter()
    .enumerate()
    {
        let p = probe(&format!("reject-{i}"));
        assert_eq!(p.check(&spec(query), false, [&left, &right]).await?, (0, 0), "{query}");
    }
    Ok(())
}

#[tokio::test]
async fn compiler_global_outer_joins_still_partition_incrementally() -> Result<()> {
    // The compiler stamps RIGHT and FULL OUTER joins with `incremental: false`;
    // `keys::parse` and `ordered_keys` must still prove and replay their partitions.
    let mut full = spec(FULL);
    full.incremental = false;
    let mut right = spec(
        r#"SELECT r.k, l.tag AS lt, r.tag AS rt FROM "$in0" l RIGHT JOIN "$in1" r ON l.k = r.k
           ORDER BY r.k NULLS LAST, lt NULLS LAST, rt NULLS LAST"#,
    );
    right.incremental = false;
    for (tag, q) in [("compiled-full", full), ("compiled-right", right)] {
        let node = tl_graph::OpNode {
            id: tl_graph::LineageId(tag.into()),
            kind: tl_graph::OpKind::Sql(q.clone()),
            inputs: Default::default(),
            outputs: Default::default(),
            actors: vec![],
            persist: tl_graph::PersistMode::Stored,
            hints: Default::default(),
            op_hash: tag.into(),
        };
        assert_eq!(tl_sql::ordered_keys(&node)?, Some((vec![0, 0], false)));
        let p = probe(tag);
        let left: Vec<Row> = (0..120).map(|k| (Some(k), k, "l")).collect();
        let mut rhs: Vec<Row> = (0..120).map(|k| (Some(k), k + 10, "r")).collect();
        let total = p.check(&q, true, [&left, &rhs]).await?.0;
        assert!(total > 10, "{tag}: expected many partitions, got {total}");
        rhs[42].1 = 999;
        let (recomputed, reused) = p.check(&q, true, [&left, &rhs]).await?;
        assert!(reused > 0, "{tag}: expected reused rows");
        touched(recomputed, 1, total);
    }
    Ok(())
}
