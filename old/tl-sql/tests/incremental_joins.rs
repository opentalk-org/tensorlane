//! Key-partition replay of N-way equijoins and grouped joins equals a fresh
//! full query after every edit, and re-evaluates only touched partitions.
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use datafusion::arrow::compute::concat_batches;
use futures::{FutureExt, TryStreamExt, stream};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, AtomicUsize, Ordering},
};
use tl_core::{Hash, Map, Result};
use tl_graph::{Field, OpKind, OpNode, PersistMode, Schema, SqlSpec, TypeSpec as Ty};
use tl_sql::{DataFusion, PartitionCache, View, ordered_keys};

type Row = (i64, Option<i64>, i64);
type Tables = Vec<Vec<Row>>;

fn spec(query: &str, columns: &[&[&str]]) -> SqlSpec {
    SqlSpec {
        query: query.into(),
        incremental: true,
        computed_filter: false,
        mask: false,
        aligned: false,
        columns: columns.iter().map(|c| c.iter().map(|s| s.to_string()).collect()).collect(),
        volatile: false,
        provenance: Default::default(),
        system_inputs: Default::default(),
    }
}

fn keys(query: &str, columns: &[&[&str]]) -> Option<Vec<usize>> {
    let node = OpNode {
        id: Default::default(),
        kind: OpKind::Sql(spec(query, columns)),
        inputs: Default::default(),
        actors: vec![],
        outputs: Default::default(),
        op_hash: Default::default(),
        persist: PersistMode::Stored,
        hints: Default::default(),
    };
    ordered_keys(&node).unwrap().map(|(columns, _)| columns)
}

const IDS: &[&str] = &["id", "k", "v"];

fn fields() -> Schema {
    vec![
        Field::new("id", Ty::Int),
        Field::new("k", Ty::Nullable(Box::new(Ty::Int))),
        Field::new("v", Ty::Int),
    ]
}

fn batch(rows: &[Row]) -> RecordBatch {
    let column =
        |f: fn(&Row) -> Option<i64>| Arc::new(rows.iter().map(f).collect::<Int64Array>()) as ArrayRef;
    RecordBatch::try_from_iter([
        ("id", column(|r| Some(r.0))),
        ("k", column(|r| r.1)),
        ("v", column(|r| Some(r.2))),
    ])
    .unwrap()
}

async fn run(sql: &DataFusion, spec: &SqlSpec, tables: &Tables) -> Result<Vec<ArrayRef>> {
    let inputs = tables.iter().map(|rows| (fields(), stream::iter([Ok(batch(rows))]))).collect();
    let out = sql.view(spec, inputs)?;
    let schema = out.schema().clone();
    let pages = out.try_collect::<Vec<_>>().await?;
    Ok(concat_batches(&schema, &pages).unwrap().columns().to_vec())
}

/// Below 64 distinct keys every key starts its own range, which ends at the
/// next distinct key. A partition is (key, next key), plus NULL, holding
/// every side in order. If the bounds join the reuse proof, a new or vanished
/// key also replays its predecessor's range.
type Part = (Option<i64>, Option<i64>);
fn partitions(tables: &Tables) -> Map<Part, Vec<Vec<Row>>> {
    let mut by_key = Map::new();
    for (i, rows) in tables.iter().enumerate() {
        for row in rows {
            by_key.entry(row.1).or_insert_with(|| vec![Vec::new(); tables.len()])[i].push(*row);
        }
    }
    let keys = by_key.keys().copied().collect::<Vec<_>>();
    by_key
        .into_iter()
        .map(|(key, sides)| {
            let next = key.and_then(|_| keys.iter().copied().find(|k| *k > key)).flatten();
            ((key, next), sides)
        })
        .collect()
}

struct Harness {
    plain: DataFusion,
    keyed: DataFusion,
    reused: Arc<AtomicU64>,
    executed: Arc<AtomicUsize>,
}

impl Harness {
    fn new(name: &str) -> Self {
        let reused = Arc::new(AtomicU64::new(0));
        let executed = Arc::new(AtomicUsize::new(0));
        // The process-wide memory index is shared with other tests and may
        // be reset, so back it with a durable map like a worker's disk.
        let store = Arc::new(Mutex::new(Map::<Hash, Vec<RecordBatch>>::new()));
        let counter = executed.clone();
        let disk: PartitionCache = Arc::new(move |key, pages| {
            let mut store = store.lock().unwrap();
            let found = match pages {
                Some(pages) => {
                    counter.fetch_add(1, Ordering::SeqCst);
                    store.insert(key, pages);
                    None
                }
                None => store.get(&key).cloned(),
            };
            async move { found }.boxed()
        });
        let scope = tl_core::digest("tl-sql-nway-test", [name.as_bytes()]);
        let keyed =
            DataFusion::new(64 << 20, 2).unwrap().with_key_partitions(scope, reused.clone(), Some(disk));
        Self { plain: DataFusion::new(64 << 20, 2).unwrap(), keyed, reused, executed }
    }

    /// Compare with a fresh query and return (partitions evaluated, rows reused).
    async fn check(
        &self,
        spec: &SqlSpec,
        previous: Option<&Tables>,
        tables: &Tables,
    ) -> Result<(usize, u64)> {
        let (executed, reused) = (self.executed.load(Ordering::SeqCst), self.reused.load(Ordering::SeqCst));
        assert_eq!(
            run(&self.keyed, spec, tables).await?,
            run(&self.plain, spec, tables).await?,
            "{}",
            spec.query
        );
        let executed = self.executed.load(Ordering::SeqCst) - executed;
        let reused = self.reused.load(Ordering::SeqCst) - reused;
        let (before, after) = (previous.map(partitions).unwrap_or_default(), partitions(tables));
        // Changed keys bound replay from below; changed ranges, which also
        // count a predecessor whose upper bound moved, bound it from above.
        let by_key = |parts: &Map<Part, Vec<Vec<Row>>>| -> Map<Option<i64>, Vec<Vec<Row>>> {
            parts.iter().map(|((key, _), sides)| (*key, sides.clone())).collect()
        };
        let (keys_before, keys_after) = (by_key(&before), by_key(&after));
        let keys = keys_after.iter().filter(|(key, sides)| keys_before.get(*key) != Some(sides)).count();
        let ranges = after.iter().filter(|(key, sides)| before.get(*key) != Some(sides)).count();
        assert!((keys..=ranges).contains(&executed), "{executed} not in {keys}..={ranges}: {}", spec.query);
        Ok((executed, reused))
    }
}

fn base() -> Tables {
    vec![
        vec![
            (1, Some(1), 10),
            (2, Some(1), 11),
            (3, Some(2), 12),
            (4, Some(3), 13),
            (5, None, 14),
            (6, Some(5), 15),
            (7, Some(6), 16),
        ],
        vec![
            (1, Some(1), 1),
            (2, Some(1), 2),
            (3, Some(2), 3),
            (4, None, 4),
            (5, Some(4), 5),
            (6, Some(5), 6),
        ],
        vec![
            (1, Some(1), 2),
            (2, Some(2), 1),
            (3, Some(2), 5),
            (4, Some(7), 3),
            (5, None, 9),
            (6, Some(5), 0),
        ],
        vec![(1, Some(1), 0), (2, Some(2), 0), (3, Some(5), 0), (4, Some(6), 0)],
    ]
}

type Edit = fn(&mut Vec<Row>);

/// Inserts, updates, deletes, moves, null keys, duplicates and keys present
/// in only some inputs, each applied to one input at a time.
fn edits() -> Vec<(&'static str, usize, Edit)> {
    vec![
        ("insert b key 3", 1, |t| t.push((7, Some(3), 7))),
        ("residual flips c", 2, |t| t[1].2 = 8),
        ("delete a key 1", 0, |t| t.retain(|r| r.1 != Some(1))),
        ("c-only key", 2, |t| t.push((7, Some(9), 1))),
        ("null key a", 0, |t| t.push((8, None, 17))),
        ("null key b", 1, |t| t.push((8, None, 8))),
        ("move b 4 to 2", 1, |t| t[4].1 = Some(2)),
        ("delete d key 2", 3, |t| t.retain(|r| r.0 != 2)),
        ("duplicate a key 2", 0, |t| t.push((9, Some(2), 12))),
        ("restore a key 1", 0, |t| t.push((1, Some(1), 10))),
    ]
}

async fn replay(name: &str, query: &str, inputs: usize) -> Result<()> {
    let spec = spec(query, &vec![IDS; inputs]);
    assert!(keys(query, &vec![IDS; inputs]).is_some(), "{query}");
    let harness = Harness::new(name);
    let mut tables = base();
    tables.truncate(inputs);
    let (executed, _) = harness.check(&spec, None, &tables).await?;
    assert!(executed > 0, "the partitioned path ran");
    let mut reused_total = 0;
    for (label, input, edit) in edits() {
        if input >= inputs {
            continue;
        }
        let previous = tables.clone();
        edit(&mut tables[input]);
        let (executed, reused) = harness.check(&spec, Some(&previous), &tables).await?;
        eprintln!(
            "{name}: {label}: {executed}/{} partitions re-evaluated, {reused} rows reused",
            partitions(&tables).len()
        );
        reused_total += reused;
    }
    assert!(reused_total > 0, "untouched partitions were served from cache");
    // An unchanged snapshot re-evaluates nothing.
    assert_eq!(harness.check(&spec, Some(&tables), &tables).await?.0, 0);
    Ok(())
}

#[tokio::test]
async fn three_way_inner_left_with_residual() -> Result<()> {
    replay(
        "three",
        r#"SELECT a.k, a.id AS aid, b.id AS bid, c.id AS cid, a.v + b.v AS s, c.v AS cv
        FROM "$in0" a JOIN "$in1" b ON a.k = b.k LEFT JOIN "$in2" c ON c.k = b.k AND c.v > 1
        ORDER BY a.k NULLS LAST, a.id, b.id, c.id"#,
        3,
    )
    .await
}

#[tokio::test]
async fn four_way_left_chain() -> Result<()> {
    replay(
        "four",
        r#"SELECT a.k, a.id AS aid, b.id AS bid, c.id AS cid, d.id AS did
        FROM "$in0" a LEFT JOIN "$in1" b ON b.k = a.k LEFT JOIN "$in2" c ON a.k = c.k
        LEFT JOIN "$in3" d ON d.k = c.k AND d.v = 0
        ORDER BY a.k NULLS FIRST, a.id, b.id, c.id, d.id"#,
        4,
    )
    .await
}

#[tokio::test]
async fn left_join_group_by_key_with_having() -> Result<()> {
    replay(
        "grouped",
        r#"SELECT a.k, COUNT(b.id) AS n, SUM(b.v) AS total
        FROM "$in0" a LEFT JOIN "$in1" b ON a.k = b.k
        GROUP BY a.k HAVING COUNT(b.id) <> 1 ORDER BY a.k NULLS LAST"#,
        2,
    )
    .await
}

#[tokio::test]
async fn three_way_group_by_key_descending() -> Result<()> {
    replay(
        "grouped-three",
        r#"SELECT a.k, COUNT(*) AS n, MAX(c.v) AS top, MIN(b.v) AS low
        FROM "$in0" a JOIN "$in1" b ON a.k = b.k LEFT JOIN "$in2" c ON c.k = a.k
        GROUP BY a.k, a.v HAVING MAX(c.v) IS NULL OR MAX(c.v) >= 2
        ORDER BY a.k DESC NULLS FIRST, a.v"#,
        3,
    )
    .await
}

#[test]
fn pipeline_shapes_are_recognised() {
    // pipelines/tts-benchmark/graph/metrics.tlane: composite conditions whose
    // first conjunct is not the key, ordered here by the shared prompt key.
    let clip: &[&str] = &["variant_id", "prompt_id", "seed", "rms"];
    let target: &[&str] = &["prompt_id", "ipa"];
    let metrics = r#"SELECT clip.prompt_id, clip.rms, heard.words, speaker.similarity, target.ipa
        FROM "$in0" clip
        JOIN "$in1" heard ON clip.variant_id = heard.variant_id AND clip.prompt_id = heard.prompt_id AND clip.seed = heard.seed
        JOIN "$in2" speaker ON clip.variant_id = speaker.variant_id AND clip.prompt_id = speaker.prompt_id
        JOIN "$in3" target ON clip.prompt_id = target.prompt_id
        ORDER BY clip.prompt_id, clip.variant_id, clip.seed"#;
    let heard: &[&str] = &["variant_id", "prompt_id", "seed", "words"];
    let speaker: &[&str] = &["variant_id", "prompt_id", "similarity"];
    assert_eq!(keys(metrics, &[clip, heard, speaker, target]), Some(vec![1, 1, 1, 0]));
    // pipelines/tts-benchmark/graph/inputs.tlane `coverage`.
    let coverage = r#"SELECT spec.provider, spec.state, COUNT(voice.variant_id) AS supplied,
        SUM(CASE WHEN voice.variant_id IS NOT NULL AND voice.exclusion IS NULL THEN 1 ELSE 0 END) AS eligible_count
        FROM "$in0" spec LEFT JOIN "$in1" voice ON spec.provider = voice.provider
        GROUP BY spec.provider, spec.state ORDER BY spec.provider"#;
    let providers: &[&str] = &["provider", "state"];
    let assignments: &[&str] = &["variant_id", "provider", "exclusion"];
    assert_eq!(keys(coverage, &[providers, assignments]), Some(vec![0, 1]));
}

#[test]
fn unproven_shapes_recompute_fully() {
    // (projection, third join, trailing clauses) over `a JOIN b ON a.k = b.k`.
    let three = [
        // The third join equates a non-key column with the key, or its key
        // with a non-key column of an earlier input.
        ("a.k", r#"JOIN "$in2" c ON c.k = a.v"#, "ORDER BY a.k"),
        ("a.k", r#"JOIN "$in2" c ON c.k = b.v"#, "ORDER BY a.k"),
        // Disjunctions never partition.
        ("a.k", r#"JOIN "$in2" c ON c.k = a.k OR c.v = 1"#, "ORDER BY a.k"),
        // RIGHT, FULL and CROSS joins inside a chain.
        ("a.k", r#"RIGHT JOIN "$in2" c ON c.k = a.k"#, "ORDER BY a.k"),
        ("a.k", r#"FULL OUTER JOIN "$in2" c ON c.k = a.k"#, "ORDER BY a.k"),
        ("a.k", r#"CROSS JOIN "$in2" c"#, "ORDER BY a.k"),
        // USING over a multi-input left side.
        ("a.k", r#"JOIN "$in2" c USING (k)"#, "ORDER BY a.k"),
        // An unqualified column present in several inputs.
        ("a.k", r#"JOIN "$in2" c ON c.k = k"#, "ORDER BY a.k"),
        // A derived table or a column-list alias.
        ("a.k", r#"JOIN (SELECT * FROM "$in2") c ON c.k = a.k"#, "ORDER BY a.k"),
        ("a.k", r#"JOIN "$in2" AS c(i, k, v) ON c.k = a.k"#, "ORDER BY a.k"),
        // Ordered by something other than the key of $in0.
        ("a.k", r#"JOIN "$in2" c ON c.k = a.k"#, "ORDER BY c.k"),
        ("a.k", r#"JOIN "$in2" c ON c.k = a.k"#, "ORDER BY a.v"),
        // HAVING without GROUP BY, and global aggregates.
        ("a.k", r#"JOIN "$in2" c ON c.k = a.k"#, "HAVING a.k > 0 ORDER BY a.k"),
        ("COUNT(*) AS n", r#"JOIN "$in2" c ON c.k = a.k"#, "ORDER BY a.k"),
        // A window not partitioned by the key, a subquery and a LIMIT.
        ("a.k, ROW_NUMBER() OVER (ORDER BY a.v) AS r", r#"JOIN "$in2" c ON c.k = a.k"#, "ORDER BY a.k"),
        ("a.k", r#"JOIN "$in2" c ON c.k = a.k"#, r#"WHERE a.v IN (SELECT v FROM "$in2") ORDER BY a.k"#),
        ("a.k", r#"JOIN "$in2" c ON c.k = a.k"#, "ORDER BY a.k LIMIT 3"),
    ];
    for (select, join, tail) in three {
        let query = format!(r#"SELECT {select} FROM "$in0" a JOIN "$in1" b ON a.k = b.k {join} {tail}"#);
        assert_eq!(keys(&query, &[IDS, IDS, IDS]), None, "{query}");
    }
    let two: &[&[&str]] = &[IDS, IDS];
    let rejected = [
        // Grouped by a LEFT-joined key, a non-key or an unqualified name.
        r#"SELECT b.k, COUNT(*) AS n FROM "$in0" a LEFT JOIN "$in1" b ON a.k = b.k GROUP BY b.k ORDER BY a.k"#,
        r#"SELECT a.v, COUNT(*) AS n FROM "$in0" a JOIN "$in1" b ON a.k = b.k GROUP BY a.v ORDER BY a.k"#,
        r#"SELECT a.v FROM "$in0" a JOIN "$in1" b ON a.k = b.k GROUP BY v ORDER BY a.k"#,
        // An input repeated beyond the bound inputs.
        r#"SELECT a.k FROM "$in0" a JOIN "$in1" b ON a.k = b.k JOIN "$in1" c ON c.k = a.k ORDER BY a.k"#,
    ];
    for query in rejected {
        assert_eq!(keys(query, two), None, "{query}");
    }
    // The established single-input and two-input shapes are unchanged.
    let joined = r#"SELECT a.k, b.v FROM "$in0" a LEFT JOIN "$in1" b ON a.k = b.k ORDER BY a.k, b.v"#;
    assert_eq!(keys(joined, two), Some(vec![1, 1]));
    let grouped = r#"SELECT k, COUNT(*) AS n FROM "$in0" GROUP BY k ORDER BY k"#;
    assert_eq!(keys(grouped, &[IDS]), Some(vec![1]));
}
