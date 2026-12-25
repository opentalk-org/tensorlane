use super::*;
use arrow_array::{ArrayRef, StringArray};
use std::time::Duration;

fn text_batch(rows: usize, bytes_per_row: usize) -> RecordBatch {
    let cell = "x".repeat(bytes_per_row);
    let col: ArrayRef = Arc::new(StringArray::from(vec![cell; rows]));
    RecordBatch::try_from_iter([("value", col)]).unwrap()
}

fn cheap_pricing() -> CostPricing {
    CostPricing {
        storage_usd_per_gb_day: 500.0,
        worker_usd_per_s: 0.0001,
        expected_reuses: 0.0,
        retention_days: 1.0,
        min_break_even_days: 1.0,
        ..Default::default()
    }
}

#[test]
fn fast_exits_to_store_on_small_or_expensive_window1() {
    let start = Instant::now();
    let mut pilot = AutoPilot::new(cheap_pricing(), start, 0);
    // 32 small rows (< 1 MiB/row) -> fast-exit to Store at Window 1.
    let out = pilot.observe(text_batch(32, 1024), 0, 0, start + Duration::from_millis(5), 0);
    let (decision, buffered) = out.expect("expected Window 1 fast-exit");
    assert_eq!(decision, PilotDecision::Store);
    assert_eq!(buffered.len(), 1);
    assert_eq!(pilot.decision(), Some(PilotDecision::Store));

    // Expensive compute on huge rows -> fast-exit to Store at Window 1.
    let expensive = CostPricing { worker_usd_per_s: 10000.0, expected_reuses: 2.0, ..cheap_pricing() };
    let mut p2 = AutoPilot::new(expensive, start, 0);
    let out2 = p2.observe(text_batch(10, 2 << 20), 0, 0, start + Duration::from_millis(50), 0);
    assert_eq!(out2.unwrap().0, PilotDecision::Store);
}

#[test]
fn drops_after_two_cheap_huge_windows_with_wait_subtraction_and_blob_accounting() {
    let start = Instant::now();
    let mut pilot = AutoPilot::new(cheap_pricing(), start, 100_000_000);
    // Window 1: 32 rows with 2 MiB own blobs each (64 MiB), 100 ms elapsed with 90 ms wait -> 10 ms compute.
    let w1 =
        pilot.observe(text_batch(32, 8), 32 * (2 << 20), 0, start + Duration::from_millis(100), 190_000_000);
    assert!(w1.is_none(), "Window 1 drop must wait for Window 2 confirmation");
    assert!(pilot.decision().is_none());

    // Window 2: another 32 rows with 2 MiB own blobs each, 15 ms compute -> locks to Drop([s1, s2]).
    let w2 =
        pilot.observe(text_batch(32, 8), 32 * (2 << 20), 0, start + Duration::from_millis(115), 190_000_000);
    let (decision, buffered) = w2.expect("expected Window 2 drop decision");
    assert_eq!(buffered.len(), 2);
    let PilotDecision::Drop([s1, s2]) = decision else { panic!("expected Drop, got {decision:?}") };
    assert!((s1.worker_s - 0.01).abs() < 1e-6);
    assert!((s2.worker_s - 0.015).abs() < 1e-6);
    assert!(s1.bytes > 32 * (1 << 20) && s2.bytes > 32 * (1 << 20));
    assert_eq!(pilot.own_blob_bytes(), 64 * (2 << 20));
}

#[test]
fn conservatively_stores_on_eof_before_two_windows() {
    let start = Instant::now();
    let mut pilot = AutoPilot::new(cheap_pricing(), start, 0);
    // Only 10 rows (total 20 MiB > 16 MiB inline cap closes Window 1, then EOF before Window 2).
    assert!(pilot.observe(text_batch(10, 2 << 20), 0, 0, start + Duration::from_millis(5), 0).is_none());
    let (decision, buffered) = pilot.finish().expect("expected conservative Store on EOF");
    assert_eq!(decision, PilotDecision::Store);
    assert_eq!(buffered.len(), 1);
}

#[test]
fn slices_single_large_batch_across_both_windows() {
    let start = Instant::now();
    let mut pilot = AutoPilot::new(cheap_pricing(), start, 0);
    let batch = text_batch(64, 8);
    let end = start + Duration::from_millis(20);
    let (t1, w1) = pilot.interpolate(end, 0, 32, 64);
    assert!(pilot.observe(batch.slice(0, 32), 32 * (2 << 20), 0, t1, w1).is_none());
    let (decision, buffered) =
        pilot.observe(batch.slice(32, 32), 32 * (2 << 20), 0, end, 0).expect("window 2 lock");
    assert_eq!(buffered.len(), 2);
    assert!(matches!(decision, PilotDecision::Drop(_)));
}
