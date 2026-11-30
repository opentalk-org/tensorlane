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
    let p = Progress { op: "f", done: 10, failed: 0, total: None, meter: &m, stalled: true };
    let rows = rows(clock.now(), &[p]);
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
