//! Database names, pins, and budgets of results.
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{Int64Array, RecordBatch};
use futures_util::stream;

use crate::session::{
    Quotas, check_pin, collect_bounded_batches, enforce_batch_budgets, parse_database_target,
};

fn numbers(values: impl IntoIterator<Item = i64>) -> RecordBatch {
    let column = Arc::new(Int64Array::from_iter_values(values));
    RecordBatch::try_from_iter([("x", column as _)]).unwrap()
}

#[test]
fn parses_database_targets() {
    assert_eq!(parse_database_target("proj").unwrap(), ("proj".into(), "main".into()));
    assert_eq!(parse_database_target("proj@exp/v2").unwrap(), ("proj".into(), "exp/v2".into()));
    for invalid in ["", "proj@", "a b", "proj@failed/run1", "proj@../escape", "proj@a\nb"] {
        assert!(parse_database_target(invalid).is_err(), "{invalid:?}");
    }
}

#[test]
fn pins_are_commit_ids() {
    let id = "0123456789abcdef".repeat(4);
    assert!(check_pin(None).is_ok() && check_pin(Some(&id)).is_ok());
    let (short, long) = (&id[1..], format!("{id}0"));
    for invalid in ["", "main", short, &long, &id.to_uppercase(), &id.replace('f', "g")] {
        assert!(check_pin(Some(invalid)).is_err(), "{invalid}");
    }
}

#[tokio::test]
async fn collect_bounded_batches_enforces_rows_bytes_and_timeout() {
    let quotas = Quotas {
        max_query_rows: 4,
        max_query_bytes: 1024 * 1024,
        query_timeout_ms: 1000,
        ..Default::default()
    };
    let soon = || Instant::now() + Duration::from_secs(5);
    let mut within = stream::iter([Ok(numbers([1, 2])), Ok(numbers([3, 4]))]);
    let batches = collect_bounded_batches(&mut within, &quotas, soon()).await.unwrap();
    assert_eq!(batches.len(), 2);
    enforce_batch_budgets(&batches, &quotas).unwrap();

    let mut rows = stream::iter([Ok(numbers([1, 2, 3])), Ok(numbers([4, 5]))]);
    let error = collect_bounded_batches(&mut rows, &quotas, soon()).await.unwrap_err();
    assert!(error.to_string().contains("row budget exceeded"), "{error}");

    let tiny = Quotas { max_query_bytes: 1, ..quotas.clone() };
    let mut bytes = stream::iter([Ok(numbers([1, 2]))]);
    let error = collect_bounded_batches(&mut bytes, &tiny, soon()).await.unwrap_err();
    assert!(error.to_string().contains("byte budget exceeded"), "{error}");
    assert!(enforce_batch_budgets(&batches, &tiny).is_err());

    // A stream that never answers, and one that never stops answering.
    let late = || Instant::now() + Duration::from_millis(30);
    let error = collect_bounded_batches(&mut stream::pending(), &quotas, late()).await.unwrap_err();
    assert!(error.to_string().contains("timed out"), "{error}");
    let mut endless = stream::repeat_with(|| Ok(numbers([])));
    let unlimited = Quotas { max_query_bytes: 0, ..quotas };
    let error = collect_bounded_batches(&mut endless, &unlimited, late()).await.unwrap_err();
    assert!(error.to_string().contains("timed out"), "{error}");
}
