//! Incremental semi and anti joins equal a fresh query after every change,
//! recompute only the touched key partitions and keep SQL NULL semantics.
use crate::{DataFusion, PartitionCache, View};
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use futures::{TryStreamExt, stream};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering::Relaxed},
};
use tl_core::{Map, Result, runtime};
use tl_graph::{Field, Schema, SqlSpec, TypeSpec};

/// `(id, k)` for both inputs. The key is column 1 on each side.
type Rows = Vec<(i64, Option<i64>)>;
type Table = Vec<Vec<Option<i64>>>;

fn spec(query: &str) -> SqlSpec {
    let names = || vec!["id".to_string(), "k".to_string()];
    SqlSpec {
        query: query.into(),
        incremental: true,
        volatile: false,
        mask: false,
        computed_filter: false,
        aligned: false,
        columns: vec![names(), names()],
        system_inputs: Default::default(),
        provenance: Default::default(),
    }
}

fn schema(nullable: bool) -> Schema {
    let key = if nullable { TypeSpec::Nullable(Box::new(TypeSpec::Int)) } else { TypeSpec::Int };
    vec![Field::new("id", TypeSpec::Int), Field::new("k", key)]
}

fn batch(rows: &Rows, nullable: bool) -> Result<RecordBatch> {
    let ids = Int64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>());
    let keys = Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>());
    let columns: Vec<ArrayRef> = vec![Arc::new(ids), Arc::new(keys)];
    RecordBatch::try_new(crate::arrow_schema(&schema(nullable))?, columns).map_err(runtime)
}

async fn run(sql: &DataFusion, query: &str, a: &Rows, b: &Rows, nullable: bool) -> Result<Table> {
    let inputs = vec![
        (schema(nullable), stream::iter(vec![batch(a, nullable)])),
        (schema(nullable), stream::iter(vec![batch(b, nullable)])),
    ];
    let pages = sql.view(&spec(query), inputs)?.try_collect::<Vec<_>>().await?;
    let mut rows = Vec::new();
    for page in pages {
        for row in 0..page.num_rows() {
            rows.push(
                page.columns()
                    .iter()
                    .map(|c| {
                        let c = c.as_any().downcast_ref::<Int64Array>().expect("integer output");
                        arrow_array::Array::is_valid(c, row).then(|| c.value(row))
                    })
                    .collect(),
            );
        }
    }
    Ok(rows)
}

/// An accelerated engine whose partition cache records every recomputed
/// partition. Lookups hit the cache, so only changed inputs recompute.
struct Accelerated {
    sql: DataFusion,
    reused: Arc<AtomicU64>,
    computed: Arc<AtomicU64>,
    computed_rows: Arc<AtomicU64>,
}

impl Accelerated {
    fn new(tag: &str) -> Result<Self> {
        let reused = Arc::new(AtomicU64::new(0));
        let computed = Arc::new(AtomicU64::new(0));
        let computed_rows = Arc::new(AtomicU64::new(0));
        let store = Arc::new(Mutex::new(Map::new()));
        let (count, rows) = (computed.clone(), computed_rows.clone());
        let disk: PartitionCache = Arc::new(move |key, put: Option<Vec<RecordBatch>>| {
            let (store, count, rows) = (store.clone(), count.clone(), rows.clone());
            Box::pin(async move {
                let mut store = store.lock().unwrap();
                let Some(pages) = put else { return store.get(&key).cloned() };
                count.fetch_add(1, Relaxed);
                rows.fetch_add(pages.iter().map(|p| p.num_rows() as u64).sum(), Relaxed);
                store.insert(key, pages);
                None
            })
        });
        let scope = tl_core::digest("semi-join-test", [tag.as_bytes()]);
        let sql = DataFusion::new(64 << 20, 2)?.with_key_partitions(scope, reused.clone(), Some(disk));
        Ok(Self { sql, reused, computed, computed_rows })
    }

    /// Returns the rows and the number of recomputed partitions. A
    /// partitioned output is assembled exactly from reused and recomputed
    /// partitions; a declined query touches neither.
    async fn step(&self, query: &str, a: &Rows, b: &Rows, nullable: bool) -> Result<(Table, u64)> {
        self.step_as(query, a, b, nullable, true).await
    }

    async fn step_as(
        &self,
        query: &str,
        a: &Rows,
        b: &Rows,
        nullable: bool,
        partitioned: bool,
    ) -> Result<(Table, u64)> {
        let before = [&self.reused, &self.computed, &self.computed_rows].map(|c| c.load(Relaxed));
        let rows = run(&self.sql, query, a, b, nullable).await?;
        let fresh = run(&DataFusion::new(64 << 20, 2)?, query, a, b, nullable).await?;
        assert_eq!(rows, fresh, "{query}");
        let [reused, computed, computed_rows] =
            [&self.reused, &self.computed, &self.computed_rows].map(|c| c.load(Relaxed));
        let assembled = reused - before[0] + computed_rows - before[2];
        assert_eq!(assembled, if partitioned { rows.len() as u64 } else { 0 }, "{query}");
        Ok((rows, computed - before[1]))
    }
}

fn ids(rows: &Table) -> Vec<i64> {
    rows.iter().map(|r| r[0].unwrap()).collect()
}

const QUERIES: [&str; 5] = [
    r#"SELECT o.id, o.k FROM "$in0" o WHERE EXISTS (SELECT 1 FROM "$in1" i WHERE i.k = o.k) ORDER BY o.k, o.id"#,
    r#"SELECT id, k FROM "$in0" o WHERE NOT EXISTS (SELECT * FROM "$in1" i WHERE o.k = i.k) ORDER BY k, id"#,
    r#"SELECT id, k FROM "$in0" WHERE k IN (SELECT k FROM "$in1") ORDER BY k DESC, id"#,
    r#"SELECT id, k FROM "$in0" WHERE id > 2 AND k NOT IN (SELECT i.k FROM "$in1" i WHERE i.id >= 100)
        ORDER BY k, id"#,
    r#"SELECT o.k, COUNT(*) AS n FROM "$in0" o WHERE EXISTS (SELECT 1 FROM "$in1" i
        WHERE i.k = o.k AND i.id > 0) GROUP BY o.k ORDER BY o.k"#,
];

#[tokio::test]
async fn semi_and_anti_joins_replay_only_touched_key_partitions() -> Result<()> {
    // Two outer rows per key 0..9, so semi joins must keep multiplicity.
    let outer: Rows = (1..=20).map(|id| (id, Some(id % 10))).collect();
    let inner: Rows = vec![(100, Some(1)), (101, Some(2)), (102, Some(2)), (103, Some(3))];
    for (n, query) in QUERIES.iter().enumerate() {
        assert!(crate::incremental::keys(&spec(query))?.is_some(), "{query}");
        let engine = Accelerated::new(&format!("steps-{n}"))?;
        let (mut a, mut b) = (outer.clone(), inner.clone());
        let (rows, computed) = engine.step(query, &a, &b, false).await?;
        assert_eq!(computed, 10, "{query}: every key is computed once");
        if n == 0 {
            // The duplicate inner key 2 never duplicates outer rows.
            assert_eq!(ids(&rows), [1, 11, 2, 12, 3, 13]);
        }
        let (_, computed) = engine.step(query, &a, &b, false).await?;
        assert_eq!(computed, 0, "{query}: unchanged inputs replay nothing");
        // One duplicate of key 2 goes away while another match remains.
        b.retain(|r| r.0 != 102);
        assert_eq!(engine.step(query, &a, &b, false).await?.1, 1, "{query}");
        // The last match of key 3 disappears.
        b.retain(|r| r.0 != 103);
        let (rows, computed) = engine.step(query, &a, &b, false).await?;
        assert_eq!(computed, 1, "{query}");
        if n == 0 {
            assert_eq!(ids(&rows), [1, 11, 2, 12]);
        }
        if n == 1 {
            assert!(ids(&rows).contains(&3) && ids(&rows).contains(&13));
        }
        // The first match of key 7 appears.
        b.push((104, Some(7)));
        assert_eq!(engine.step(query, &a, &b, false).await?.1, 1, "{query}");
        // Outer insert (key 5), move (4 -> 6) and delete (key 9).
        a.push((21, Some(5)));
        a.iter_mut().filter(|r| r.0 == 4).for_each(|r| r.1 = Some(6));
        a.retain(|r| r.0 != 9);
        assert_eq!(engine.step(query, &a, &b, false).await?.1, 4, "{query}");
        // An inner update moves a match from key 1 to key 8.
        b.iter_mut().filter(|r| r.0 == 100).for_each(|r| r.1 = Some(8));
        assert_eq!(engine.step(query, &a, &b, false).await?.1, 2, "{query}");
    }
    Ok(())
}

#[tokio::test]
async fn null_outer_keys_never_match() -> Result<()> {
    let outer: Rows = vec![(1, Some(1)), (2, None), (3, Some(2)), (4, None)];
    let inner: Rows = vec![(10, Some(1)), (11, None)];
    let cases = [
        (
            r#"SELECT o.id FROM "$in0" o WHERE EXISTS (SELECT 1 FROM "$in1" i WHERE i.k = o.k)
            ORDER BY o.k NULLS LAST, o.id"#,
            vec![1],
        ),
        (
            r#"SELECT o.id FROM "$in0" o WHERE NOT EXISTS (SELECT 1 FROM "$in1" i WHERE i.k = o.k)
            ORDER BY o.k NULLS LAST, o.id"#,
            vec![3, 2, 4],
        ),
        (r#"SELECT id FROM "$in0" WHERE k IN (SELECT k FROM "$in1") ORDER BY k NULLS FIRST, id"#, vec![1]),
    ];
    for (n, (query, expected)) in cases.into_iter().enumerate() {
        let engine = Accelerated::new(&format!("nulls-{n}"))?;
        let (rows, computed) = engine.step(query, &outer, &inner, true).await?;
        assert_eq!(ids(&rows), expected, "{query}");
        // Keys 1, 2 and NULL each run as their own partition.
        assert_eq!(computed, 3, "{query}");
        let mut b = inner.clone();
        b.retain(|r| r.1.is_some());
        assert_eq!(engine.step(query, &outer, &b, true).await?.1, 1, "{query}");
    }
    Ok(())
}

#[tokio::test]
async fn not_in_keeps_three_valued_logic() -> Result<()> {
    let query = r#"SELECT id FROM "$in0" WHERE k NOT IN (SELECT k FROM "$in1") ORDER BY k NULLS LAST, id"#;
    let outer: Rows = vec![(1, Some(1)), (2, None), (3, Some(2)), (4, Some(3))];
    let engine = Accelerated::new("not-in")?;
    let cases: [(Rows, Vec<i64>); 4] = [
        // A NULL in the subquery makes every unmatched comparison UNKNOWN.
        (vec![(10, Some(1)), (11, None)], vec![]),
        // NULL outer keys are UNKNOWN against a non-empty subquery.
        (vec![(10, Some(1))], vec![3, 4]),
        // Against an empty subquery NOT IN is TRUE, even for NULL.
        (vec![], vec![1, 3, 4, 2]),
        (vec![(11, None)], vec![]),
    ];
    for (inner, expected) in cases {
        let (rows, computed) = engine.step_as(query, &outer, &inner, true, false).await?;
        assert_eq!(ids(&rows), expected, "{inner:?}");
        // A NULL anywhere is global for NOT IN, so nullable keys run whole.
        assert_eq!(computed, 0);
    }
    Ok(())
}

#[test]
fn only_exact_equi_semi_shapes_partition() -> Result<()> {
    let keyed = |sql: &str| crate::incremental::keys(&spec(sql)).map(|k| k.map(|k| k.columns));
    let outer = r#"SELECT o.id FROM "$in0" o WHERE "#;
    for supported in [
        r#"EXISTS (SELECT 1 FROM "$in1" i WHERE i.k = o.k) ORDER BY o.k"#,
        r#"NOT EXISTS (SELECT 1 FROM "$in1" i WHERE (o.k = i.k AND i.id > 3)) AND o.id < 9 ORDER BY o.k"#,
        r#"o.k IN (SELECT DISTINCT i.k FROM "$in1" i WHERE i.id <> 4) ORDER BY o.k DESC"#,
        r#"k NOT IN (SELECT k FROM "$in1") ORDER BY k"#,
    ] {
        assert_eq!(keyed(&format!("{outer}{supported}"))?, Some(vec![1, 1]), "{supported}");
    }
    for unsupported in [
        // A second correlated predicate or a non-equi correlation.
        r#"EXISTS (SELECT 1 FROM "$in1" i WHERE i.k = o.k AND i.id = o.id) ORDER BY o.k"#,
        r#"EXISTS (SELECT 1 FROM "$in1" i WHERE i.k < o.k) ORDER BY o.k"#,
        r#"EXISTS (SELECT 1 FROM "$in1" i WHERE i.k = o.k OR i.id = 1) ORDER BY o.k"#,
        // The correlated column is not the leading order key.
        r#"EXISTS (SELECT 1 FROM "$in1" i WHERE i.k = o.id) ORDER BY o.k"#,
        r#"o.id IN (SELECT i.k FROM "$in1" i) ORDER BY o.k"#,
        // An unqualified name the inner table lacks binds to the outer row.
        r#"EXISTS (SELECT 1 FROM "$in1" i WHERE i.k = o.k AND missing = 1) ORDER BY o.k"#,
        // A shared qualifier binds both sides to the inner table.
        r#"EXISTS (SELECT 1 FROM "$in1" O WHERE O.k = o.k) ORDER BY o.k"#,
        // Unqualified `k` is the inner column, so this is uncorrelated.
        r#"EXISTS (SELECT 1 FROM "$in1" i WHERE i.k = k) ORDER BY o.k"#,
        r#"k IN (SELECT i.k FROM "$in1" i WHERE i.id = o.id) ORDER BY o.k"#,
        r#"k IN (SELECT i.k + 1 FROM "$in1" i) ORDER BY o.k"#,
        r#"k IN (SELECT i.k FROM "$in1" i LIMIT 1) ORDER BY o.k"#,
        r#"k IN (SELECT i.k FROM "$in1" i GROUP BY i.k HAVING COUNT(*) > 1) ORDER BY o.k"#,
        // Not a top-level conjunct, or more than one subquery.
        r#"o.id > 3 OR EXISTS (SELECT 1 FROM "$in1" i WHERE i.k = o.k) ORDER BY o.k"#,
        r#"NOT (k IN (SELECT k FROM "$in1")) ORDER BY o.k"#,
        r#"k IN (SELECT k FROM "$in1") AND k NOT IN (SELECT id FROM "$in1") ORDER BY o.k"#,
        // Missing explicit key order.
        r#"EXISTS (SELECT 1 FROM "$in1" i WHERE i.k = o.k)"#,
    ] {
        assert_eq!(keyed(&format!("{outer}{unsupported}"))?, None, "{unsupported}");
    }
    let projected = r#"SELECT k IN (SELECT k FROM "$in1") AS hit FROM "$in0" ORDER BY k"#;
    assert_eq!(keyed(projected)?, None);
    let ungrouped = r#"SELECT o.id FROM "$in0" o WHERE EXISTS (SELECT 1 FROM "$in1" i WHERE i.k = o.k)
        GROUP BY o.id ORDER BY o.k"#;
    assert_eq!(keyed(ungrouped)?, None);
    Ok(())
}
