use super::*;
use fg_testkit::FakeClock;

#[test]
fn stall_detected_after_60_s_without_a_commit() {
    let (clock, mut m) = (FakeClock::default(), Meter::default());
    m.sample(clock.now(), 10);
    clock.advance(Duration::from_secs(59));
    assert!(!m.stalled(clock.now(), Duration::ZERO, true));
    clock.advance(Duration::from_secs(1));
    assert!(m.stalled(clock.now(), Duration::ZERO, true), "60 s with work in flight");
    assert!(!m.stalled(clock.now(), Duration::ZERO, false), "an idle table never stalls");
    let p = Progress {
        op: "f",
        done: 10,
        cached: 0,
        failed: 0,
        total: None,
        workers: 1,
        meter: &m,
        stalled: true,
    };
    let rows = status_rows(clock.now(), &[p]);
    let status = rows.column_by_name("status").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(status.value(0), "STALL DETECTED");
}

#[test]
fn rolling_rates_and_eta() {
    let (clock, mut m) = (FakeClock::default(), Meter::default());
    for i in 0..=60 {
        m.sample(clock.now(), i * 100);
        clock.advance(Duration::from_secs(10));
    }
    let now = clock.now();
    assert!((m.rate(now, Duration::from_secs(300)) - 10.0).abs() < 1e-9, "100 rows per 10 s");
    assert!((m.rate(now, Duration::from_secs(900)) - 10.0).abs() < 1e-9);
    assert_eq!(m.eta(now, Some(7000)), Some(Duration::from_secs(100)), "1,000 rows left at 10/s");
    assert_eq!(m.eta(now, None), None, "unknown totals stay unknown");
    assert!(m.samples.len() <= 91, "15 minutes of samples at most");
}

#[test]
fn progress_has_the_contract_columns_and_pending_adds_up() {
    use arrow_array::{Array, Int64Array};
    let (clock, m) = (FakeClock::default(), Meter::default());
    clock.advance(Duration::from_secs(4));
    let p = Progress {
        op: "f",
        done: 8,
        cached: 3,
        failed: 1,
        total: Some(20),
        workers: 2,
        meter: &m,
        stalled: false,
    };
    let rows = rows(clock.now(), &[p]);
    let names: Vec<_> = rows.schema().fields().iter().map(|f| f.name().clone()).collect();
    assert_eq!(names, ["op", "rows_in", "done", "cached", "pending", "failed", "throughput", "workers"]);
    let int =
        |c: &str| rows.column_by_name(c).unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0);
    assert_eq!(
        [int("rows_in"), int("pending"), int("workers")],
        [20, 8, 2],
        "pending = rows_in - done - cached - failed"
    );
    let tp = rows.column_by_name("throughput").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
    assert!(tp.is_valid(0) && (tp.value(0) - 2.0).abs() < 1e-9, "done per elapsed second");
}

#[tokio::test]
async fn an_ended_jobs_progress_survives_a_restart() {
    // Ended jobs kept their final rows in memory only (the last 256): a restart lost them.
    let (c, s) = crate::leases::tests::coordinator().await;
    let job = crate::leases::tests::run(&c).await;
    c.cancel(job).await;
    let ops = |b: &RecordBatch| b.column_by_name("op").map(|o| o.len()).unwrap_or(0);
    assert_eq!(ops(&c.0.progress(job).await), 1, "one row per op once it ended");
    c.shutdown().await.unwrap();
    let store = fg_store::objstore::Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let catalog =
        fg_store::catalog::Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    let ms = Duration::from_millis;
    let config =
        crate::Config { commit_interval: ms(50), window: 1 << 20, beat: ms(200), lease_ttl: ms(600) };
    let again = crate::Coordinator::open(store, catalog, config).await.unwrap();
    assert_eq!(ops(&again.0.progress(job).await), 1, "read from the job's catalog row");
}
