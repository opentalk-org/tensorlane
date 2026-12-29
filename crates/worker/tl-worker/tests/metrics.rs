//! Counters under contention, and the ring of loop points that forgets the oldest.
use tl_worker::{LoopMetricPoint, MetricCollector};

fn point(iteration: u32) -> LoopMetricPoint {
    LoopMetricPoint {
        project: "project".into(),
        branch: "main".into(),
        run_id: "run".into(),
        op: "train".into(),
        iteration,
        timestamp_ms: 0,
        metrics: [("loss".to_owned(), 0.5)].into(),
    }
}

#[test]
fn concurrent_counts_add_up() {
    let metrics = MetricCollector::default();
    std::thread::scope(|scope| {
        for thread in 0..8 {
            let metrics = &metrics;
            scope.spawn(move || {
                for i in 0..1000_u64 {
                    let unit = metrics.start_unit();
                    metrics.record_call(i % 4 == 0);
                    metrics.record_fused_batch();
                    metrics.record_bytes_in(3);
                    metrics.record_bytes_out(2);
                    metrics.record_tee_spill(1);
                    if thread % 2 == 0 {
                        unit.complete();
                    }
                }
            });
        }
    });
    let seen = metrics.snapshot();
    assert_eq!((seen.active_units, seen.completed_units, seen.failed_units), (0, 4000, 4000));
    assert_eq!((seen.calls, seen.call_errors, seen.fused_batches), (8000, 2000, 8000));
    assert_eq!((seen.bytes_in, seen.bytes_out, seen.tee_spilled_bytes), (24_000, 16_000, 8000));
}

#[test]
fn units_are_active_until_their_guard_drops() {
    let metrics = MetricCollector::default();
    let (first, second) = (metrics.start_unit(), metrics.start_unit());
    assert_eq!(metrics.snapshot().active_units, 2);
    first.complete();
    drop(second);
    let seen = metrics.snapshot();
    assert_eq!((seen.active_units, seen.completed_units, seen.failed_units), (0, 1, 1));
}

#[test]
fn a_full_ring_drops_the_oldest_points() {
    let metrics = MetricCollector::new(4);
    assert_eq!(metrics.record_loop_points((0..3).map(point)), 0);
    assert_eq!(metrics.record_loop_points((3..10).map(point)), 6);
    let seen = metrics.snapshot();
    assert_eq!((seen.loop_points_emitted, seen.loop_points_buffered, seen.loop_points_dropped), (10, 4, 6));
    let steps = |points: Vec<LoopMetricPoint>| points.iter().map(|point| point.iteration).collect::<Vec<_>>();
    assert_eq!(steps(metrics.recent_loop_points(3)), [7, 8, 9]);
    assert_eq!(steps(metrics.drain_loop_points(3)), [6, 7, 8]);
    assert_eq!(steps(metrics.drain_loop_points(3)), [9]);
    assert_eq!(metrics.snapshot().loop_points_buffered, 0);
}
