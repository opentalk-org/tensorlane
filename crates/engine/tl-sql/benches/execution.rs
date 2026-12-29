//! cargo bench -p tl-sql --bench execution
//! Isolate peak RSS by process. Reuse resident Arrow buffers on both paths,
//! including the same number of input batches and a single partition.
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use datafusion::{
    datasource::MemTable,
    prelude::{SessionConfig, SessionContext},
};
use futures::{Stream, StreamExt, stream};
use std::{
    process::Command,
    sync::Arc,
    time::{Duration, Instant},
};
use tl_api::Query;
use tl_core::Map;
use tl_graph::{Field, TypeSpec};
use tl_run::StoreId;
use tl_sql::{CatalogView, DataFusion, Engine};

const SQL: &str = "SELECT k * 3 + 1 AS score FROM items WHERE k >= 1024";
const ROWS: usize = 8192;
const BATCHES: usize = 1024;

async fn measure<E: std::fmt::Debug>(
    started: Instant,
    output: impl Stream<Item = Result<RecordBatch, E>>,
) -> (Duration, Duration) {
    let mut output = std::pin::pin!(output);
    let mut first = None;
    let mut rows = 0;
    let mut total = 0;
    while let Some(batch) = output.next().await {
        let batch = batch.unwrap();
        first.get_or_insert_with(|| started.elapsed());
        rows += batch.num_rows();
        let data = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        total += data.values().iter().sum::<i64>();
    }
    let elapsed = started.elapsed();
    assert_eq!(rows, (ROWS - 1024) * BATCHES);
    assert_eq!(total, (1024..ROWS as i64).map(|k| k * 3 + 1).sum::<i64>() * BATCHES as i64);
    (first.unwrap(), elapsed)
}

fn main() {
    if let Ok(case) = std::env::var("TL_SQL_BENCH_CASE") {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(run(&case));
        return;
    }
    for case in ["DataFusion", "tl-sql"] {
        let status =
            Command::new(std::env::current_exe().unwrap()).env("TL_SQL_BENCH_CASE", case).status().unwrap();
        assert!(status.success());
    }
}

async fn run(case: &str) {
    let values = Arc::new(Int64Array::from_iter_values(0..ROWS as i64)) as ArrayRef;
    let data = RecordBatch::try_from_iter([("k", values)]).unwrap();
    let mut samples = Vec::new();
    if case == "DataFusion" {
        let context = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
        let table = MemTable::try_new(data.schema(), vec![vec![data; BATCHES]]).unwrap();
        context.register_table("items", Arc::new(table)).unwrap();
        for _ in 0..10 {
            let start = Instant::now();
            let output = context.sql(SQL).await.unwrap().execute_stream().await.unwrap();
            samples.push(measure(start, output).await);
        }
    } else {
        let db = DataFusion::new(64 << 20, 1).unwrap();
        let views = [CatalogView {
            store: StoreId("bench".into()),
            commit: "snapshot".into(),
            alias: None,
            tables: Map::from([(
                "items".into(),
                ("root".into(), vec![Field::new("k", TypeSpec::Int)].into()),
            )]),
        }];
        for _ in 0..10 {
            let start = Instant::now();
            let data = data.clone();
            let request = Query { statement: SQL.into(), parameters: Default::default() };
            let output = db
                .query(request, &views, move |scan| {
                    assert_eq!(scan.projection, [0]);
                    let data = data.clone();
                    stream::repeat_with(move || Ok(data.clone())).take(BATCHES)
                })
                .await
                .unwrap();
            samples.push(measure(start, output).await);
        }
    }
    samples.remove(0);
    samples.sort_by_key(|s| s.0);
    let first = samples[4].0;
    samples.sort_by_key(|s| s.1);
    let seconds = samples[4].1.as_secs_f64();
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let peak = status.lines().find(|line| line.starts_with("VmHWM:")).unwrap_or("RSS unavailable");
    println!(
        "{case} median of 9, first {first:?}, {:.2}M input rows/s, {:.2} ms, {peak}",
        (ROWS * BATCHES) as f64 / seconds / 1e6,
        seconds * 1e3
    );
}
