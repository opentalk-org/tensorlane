//! Exercise the real optimized plan, including filter flush and ordinals.
use super::*;
use arrow_array::{ArrayRef, Int64Array};
use datafusion::{
    arrow::datatypes::DataType,
    logical_expr::{ColumnarValue, Volatility, create_udf},
};
use std::{
    sync::{Condvar, Mutex},
    time::Duration,
};
use tl_graph::{Field, TypeSpec};

fn page(values: &[i64]) -> Result<RecordBatch> {
    RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from(values.to_vec())) as ArrayRef)])
        .map_err(runtime)
}

#[test]
fn all_runtime_dependent_functions_force_a_new_query() -> Result<()> {
    let state = DataFusion::new(1 << 20, 1)?.context.state();
    for (name, f) in state.scalar_functions() {
        if f.signature().volatility != Volatility::Immutable {
            assert!(SqlSpec::observes_runtime(name), "unclassified runtime SQL function {name}");
        }
    }
    Ok(())
}

fn filter(text: &str) -> SqlSpec {
    SqlSpec {
        query: text.into(),
        incremental: true,
        computed_filter: false,
        mask: true,
        aligned: false,
        columns: vec![vec!["v".into()]],
        volatile: false,
        provenance: Default::default(),
        system_inputs: Default::default(),
    }
}
fn fields() -> Schema {
    vec![Field::new("v", TypeSpec::Int)]
}

// The first expression cannot finish until the second page is executing on
// another thread. Bound the failure path even if a serial plan is restored.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn sql_parallel_filter_reorders_reverse_completions() -> Result<()> {
    let sql = DataFusion::new(1 << 22, 2)?;
    let gate = Arc::new((Mutex::new((false, Vec::new())), Condvar::new()));
    let record = gate.clone();
    sql.context.register_udf(create_udf(
        "mark",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Volatile,
        Arc::new(move |args| {
            let ColumnarValue::Array(a) = &args[0] else { panic!("expected input") };
            let v = a.as_any().downcast_ref::<Int64Array>().unwrap().value(0);
            let (seen, ready) = &*record;
            let mut state = seen.lock().unwrap();
            if v == 2 {
                state.0 = true;
                ready.notify_all();
            }
            let (mut current, timeout) =
                ready
                    .wait_timeout_while(state, Duration::from_secs(2), |s| {
                        if v == 2 { s.1.is_empty() } else { !s.0 }
                    })
                    .unwrap();
            if timeout.timed_out() {
                return Err(DataFusionError::Execution("SQL pages ran serially".into()));
            }
            current.1.push((v, std::thread::current().id()));
            ready.notify_all();
            Ok(args[0].clone())
        }),
    ));
    let input = stream::iter([page(&[2, 0, 4]), page(&[9, 7])]);
    let spec = filter("SELECT mark(v) AS x FROM \"$in0\" WHERE v > 0");
    let batches = sql.filtered(&spec, vec![(fields(), input)])?.try_collect::<Vec<_>>().await?;
    let state = gate.0.lock().unwrap();
    let order = &state.1;
    assert_eq!(order.iter().map(|x| x.0).collect::<Vec<_>>(), [9, 2]);
    assert_ne!(order[0].1, order[1].1);
    let ints = |i| {
        batches
            .iter()
            .flat_map(|b| b.column(i).as_any().downcast_ref::<Int64Array>().unwrap().values().iter().copied())
            .collect::<Vec<_>>()
    };
    assert_eq!(ints(0), [2, 4, 9, 7]);
    assert_eq!(ints(1), [0, 2, 3, 4]);
    Ok(())
}

#[tokio::test]
async fn sql_filtered_first_survivor_does_not_wait_for_second_page() -> Result<()> {
    let sql = DataFusion::new(1 << 22, 2)?;
    let input = stream::iter([page(&[0, 11])]).chain(stream::pending());
    let mut output =
        sql.filtered(&filter("SELECT v + 1 AS x FROM \"$in0\" WHERE v > 0"), vec![(fields(), input)])?;
    let first = tokio::time::timeout(Duration::from_secs(1), output.try_next())
        .await
        .expect("waited for next input")?
        .unwrap();
    assert_eq!(first.column(0).as_ref(), &Int64Array::from(vec![12]));
    assert_eq!(first.column(1).as_ref(), &Int64Array::from(vec![1]));
    Ok(())
}

#[tokio::test]
async fn sort_uses_only_the_assigned_spill_space() -> Result<()> {
    for budget in [1, 32 << 20] {
        let sql = DataFusion::with_spill(12 << 20, 1, budget)?;
        let mut sort = filter(r#"SELECT v FROM "$in0" ORDER BY v"#);
        sort.mask = false;
        let pages = stream::iter((0..80).rev().map(|n| {
            let start = n * 8192;
            page(&(start..start + 8192).rev().collect::<Vec<_>>())
        }));
        let mut rows = sql.view(&sort, vec![(fields(), pages)])?;
        if budget == 1 {
            let err = rows.try_next().await.unwrap_err();
            assert!(err.to_string().contains("disk") || err.to_string().contains("temp"), "{err}");
            assert!(rows.try_next().await?.is_none());
        } else {
            let mut next = 0;
            while let Some(batch) = rows.try_next().await? {
                for value in batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap() {
                    assert_eq!(value, Some(next));
                    next += 1;
                }
            }
            assert_eq!(next, 80 * 8192);
        }
        assert_eq!(sql.context.runtime_env().disk_manager.used_disk_space(), 0);
    }
    Ok(())
}
