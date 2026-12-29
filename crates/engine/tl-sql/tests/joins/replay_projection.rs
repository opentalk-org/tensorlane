//! A pipeline input scanned by several readers (self-join, repeated CTE)
//! buffers only the columns some reader projects. A heavy unused column
//! must not count against the query memory pool.
use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use futures::{TryStreamExt, stream};
use std::sync::Arc;
use tl_core::Result;
use tl_graph::{Field, Schema, SqlSpec, TypeSpec as Ty};
use tl_sql::{DataFusion, View};

const BATCHES: i64 = 64;
const ROWS: i64 = 64;
// 64 * 64 rows * 4 KiB = 16 MiB of payload, four times the memory pool.
const PAYLOAD: usize = 4096;
const POOL: usize = 4 << 20;

fn fields() -> Schema {
    vec![Field::new("x", Ty::Int), Field::new("payload", Ty::Str)]
}

fn spec(query: &str) -> SqlSpec {
    SqlSpec {
        query: query.replace("feed", r#""$in0""#),
        incremental: false,
        computed_filter: false,
        mask: false,
        aligned: false,
        columns: vec![vec!["x".into(), "payload".into()]],
        volatile: false,
        provenance: Default::default(),
        system_inputs: Default::default(),
    }
}

fn input() -> impl futures::Stream<Item = Result<RecordBatch>> + Send + 'static {
    stream::iter((0..BATCHES).map(|b| {
        let x = Arc::new(Int64Array::from_iter_values(b * ROWS..(b + 1) * ROWS)) as ArrayRef;
        let heavy = "p".repeat(PAYLOAD);
        let payload = Arc::new(StringArray::from_iter_values((0..ROWS).map(|_| heavy.as_str()))) as ArrayRef;
        Ok(RecordBatch::try_from_iter([("x", x), ("payload", payload)]).unwrap())
    }))
}

async fn total(query: &str, pool: usize) -> Result<(usize, i64)> {
    let engine = DataFusion::new(pool, 1)?;
    let batches = engine.view(&spec(query), vec![(fields(), input())])?.try_collect::<Vec<_>>().await?;
    let mut rows = 0;
    let mut sum = 0;
    for batch in batches {
        rows += batch.num_rows();
        let x = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        sum += x.values().iter().sum::<i64>();
    }
    Ok((rows, sum))
}

#[tokio::test]
async fn self_join_and_cte_do_not_buffer_unused_heavy_columns() -> Result<()> {
    let n = BATCHES * ROWS;
    let all = (n * (n - 1) / 2, n as usize);
    let (rows, sum) = total("SELECT a.x FROM feed a JOIN feed b ON a.x = b.x", POOL).await?;
    assert_eq!((sum, rows), all);
    let cte = "WITH t AS (SELECT x FROM feed) SELECT t.x FROM t JOIN t AS u ON t.x = u.x";
    let (rows, sum) = total(cte, POOL).await?;
    assert_eq!((sum, rows), all);
    // Control: once a reader needs the payload, the same pool is too small,
    // so the passing queries above prove the payload was never buffered.
    let heavy = "SELECT a.x, length(b.payload) AS l FROM feed a JOIN feed b ON a.x = b.x";
    let err = total(heavy, POOL).await.expect_err("16 MiB payload fit a 4 MiB pool");
    assert!(err.to_string().to_lowercase().contains("resources exhausted"), "{err}");
    let (rows, sum) = total(heavy, 256 << 20).await?;
    assert_eq!((sum, rows), all);
    Ok(())
}

#[tokio::test]
async fn count_only_readers_keep_row_counts() -> Result<()> {
    let engine = DataFusion::new(POOL, 1)?;
    let query = "SELECT (SELECT count(*) FROM feed) AS a, (SELECT count(*) FROM feed) AS b";
    let batches = engine.view(&spec(query), vec![(fields(), input())])?.try_collect::<Vec<_>>().await?;
    let row = &batches.iter().find(|b| b.num_rows() > 0).unwrap();
    for column in row.columns() {
        let count = column.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(count.value(0), BATCHES * ROWS);
    }
    Ok(())
}
