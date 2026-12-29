//! What a partitioned query holds, and how it falls back to the plain plan.
use super::super::*;
use crate::View;
use arrow_array::{ArrayRef, BooleanArray, Int64Array, StringArray};
use futures::Stream;
use std::{
    pin::Pin,
    task::{Context, Poll},
};
use tl_graph::Field;

/// A stream that breaks when polled after its end, as `Stream` allows.
struct Once(std::vec::IntoIter<RecordBatch>, bool);

impl Stream for Once {
    type Item = Result<RecordBatch>;
    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        assert!(!self.1, "polled after the end");
        let page = self.0.next();
        self.1 = page.is_none();
        Poll::Ready(page.map(Ok))
    }
}

fn fields() -> Schema {
    vec![Field::new("k", TypeSpec::Int), Field::new("v", TypeSpec::Str)]
}

fn page(keys: std::ops::Range<i64>, width: usize) -> RecordBatch {
    let values = StringArray::from_iter_values(keys.clone().map(|k| format!("{k}{}", "x".repeat(width))));
    let columns = [("k", Arc::new(Int64Array::from_iter_values(keys)) as ArrayRef), ("v", Arc::new(values))];
    RecordBatch::try_from_iter(columns).unwrap()
}

fn spec(query: &str, inputs: usize, incremental: bool) -> SqlSpec {
    SqlSpec {
        query: query.into(),
        incremental,
        computed_filter: false,
        mask: false,
        aligned: false,
        columns: vec![vec!["k".into(), "v".into()]; inputs],
        volatile: false,
        provenance: Default::default(),
        system_inputs: Default::default(),
    }
}

fn partitioned(engine: DataFusion) -> DataFusion {
    engine.with_key_partitions("bounds".into(), Default::default(), None)
}

async fn count(engine: &DataFusion, spec: &SqlSpec, inputs: Vec<Vec<RecordBatch>>) -> Result<usize> {
    let inputs = inputs.into_iter().map(|pages| (fields(), Once(pages.into_iter(), false))).collect();
    let pages: Vec<RecordBatch> = engine.view(spec, inputs)?.try_collect().await?;
    Ok(pages.iter().map(RecordBatch::num_rows).sum())
}

#[tokio::test]
async fn a_fallback_never_polls_an_input_after_its_end() -> Result<()> {
    let join = r#"SELECT a.k, b.v FROM "$in0" a JOIN "$in1" b ON a.k = b.k ORDER BY a.k"#;
    let small = || vec![page(0..100, 1)];
    // Over the dense budget, so the drained left side is chained again.
    let large = || (0..6).map(|i| page(i * 1000..(i + 1) * 1000, 1000)).collect::<Vec<_>>();
    let engines = [
        ("plain", DataFusion::new(256 << 20, 2)?),
        ("streamed", DataFusion::with_spill(256 << 20, 2, 1 << 30)?),
        ("small pool", DataFusion::with_spill(24 << 20, 1, 1 << 30)?),
    ];
    for (name, engine) in engines {
        let rows = count(&partitioned(engine), &spec(join, 2, true), vec![small(), large()]).await?;
        assert_eq!(rows, 100, "{name}");
    }
    let cross = spec(r#"SELECT a.k, b.v FROM "$in0" a CROSS JOIN "$in1" b"#, 2, false);
    let engine = partitioned(DataFusion::new(256 << 20, 2)?);
    // Many broadcast rows, a product over the bound, then a left side over it.
    let wide = || (0..2).map(|i| page(i * 1000..(i + 1) * 1000, 500)).collect::<Vec<_>>();
    for (left, right, rows) in
        [(small(), vec![page(0..5000, 1)], 500_000), (wide(), small(), 200_000), (large(), small(), 600_000)]
    {
        assert_eq!(count(&engine, &cross, vec![left, right]).await?, rows);
    }
    Ok(())
}

#[test]
fn a_page_weighs_its_rows_and_not_just_its_buffers() {
    let flags: ArrayRef = Arc::new(BooleanArray::from(vec![true; 1 << 20]));
    let page = RecordBatch::try_from_iter([("k", flags)]).unwrap();
    assert!(page.get_array_memory_size() < INPUT / 8);
    assert!(weigh(&page) > INPUT, "a million keys do not fit the budget");
}

#[tokio::test]
async fn an_output_over_the_bound_is_released_at_once() -> Result<()> {
    let query = r#"SELECT k, repeat(v, 100) AS w, count(*) AS n FROM "$in0" GROUP BY k, v ORDER BY k"#;
    let spec = spec(query, 1, true);
    let engine = DataFusion::new(256 << 20, 1)?;
    let index = Index::default();
    let policy = Policy { scope: "s".into(), reused: Default::default(), index: index.clone(), disk: None };
    let keys = keys::parse(&spec)?.unwrap();
    let dense = vec![page(0..2000, 100)];
    let parts = buckets::split(&dense, &keys, KEYS)?;
    let mut run = Runner {
        engine,
        spec,
        scope: "s".into(),
        policy,
        fields: vec![fields()],
        dense,
        parts: parts.into_iter(),
        current: None,
        pending: Cache::default(),
    };
    let (mut rows, mut most) = (0, 0);
    while let Some((page, next)) = run.next().await? {
        run = next;
        rows += page.num_rows();
        let held = run.pending.entries.values().map(|pages| lru::Lru::weigh(pages)).sum::<usize>();
        assert!(held <= OUTPUT, "holds {held} bytes");
        assert!(run.pending.weight <= OUTPUT || held == 0, "holds pages that nothing will reuse");
        most = most.max(run.pending.weight);
    }
    assert_eq!(rows, 2000);
    assert!(most > OUTPUT, "the output of {most} bytes never passed the bound");
    assert!(index.lock().keys().is_empty(), "an incomplete result was published");
    Ok(())
}

#[tokio::test]
async fn clones_of_an_engine_share_its_index_and_other_engines_do_not() -> Result<()> {
    let grouped = spec(r#"SELECT k, count(*) AS n FROM "$in0" GROUP BY k ORDER BY k"#, 1, true);
    let engine = DataFusion::new(64 << 20, 1)?;
    let reuse = async |engine: &DataFusion| -> Result<u64> {
        let reused = Arc::new(AtomicU64::new(0));
        let engine = engine.clone().with_key_partitions("shared".into(), reused.clone(), None);
        assert_eq!(count(&engine, &grouped, vec![vec![page(0..500, 1)]]).await?, 500);
        Ok(reused.load(Ordering::Relaxed))
    };
    assert_eq!(reuse(&engine).await?, 0);
    assert_eq!(reuse(&engine).await?, 500);
    assert_eq!(reuse(&DataFusion::new(64 << 20, 1)?).await?, 0);
    Ok(())
}

#[test]
fn a_panic_elsewhere_does_not_disable_the_index() {
    let index = Index::default();
    index.lock().insert("a".into(), vec![page(0..1, 1)]);
    let held = index.clone();
    let panicked = std::thread::spawn(move || {
        let _guard = held.lock();
        panic!("while the index is held");
    });
    assert!(panicked.join().is_err());
    assert_eq!(index.lock().get(&"a".into()).map(|pages| pages.len()), Some(1));
}

#[test]
fn equal_types_have_one_query_identity() -> Result<()> {
    use datafusion::arrow::datatypes::{DataType, Field as Column};
    let policy =
        Policy { scope: "s".into(), reused: Default::default(), index: Index::default(), disk: None };
    let query = spec("SELECT 1", 1, true);
    // Arrow keeps metadata in a hash map, which iterates in any order.
    let identity = |names: Vec<usize>| {
        let notes = names.iter().map(|n| (format!("note {n}"), n.to_string())).collect();
        let output = ArrowSchema::new(vec![Column::new("k", DataType::Int64, false).with_metadata(notes)]);
        policy.query("test", &query, &[fields()], &output)
    };
    let first = identity((0..50).collect())?;
    for _ in 0..8 {
        assert_eq!(identity((0..50).rev().collect())?, first);
    }
    Ok(())
}
