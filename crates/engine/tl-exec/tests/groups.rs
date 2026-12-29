//! Grouped scopes: independent iterators, windows, ranks, recorded delivery
//! orders and the replay of unchanged groups.
#[path = "support/job.rs"]
mod job;
#[path = "groups/replay.rs"]
mod replay;
#[path = "groups/support.rs"]
mod support;

use support::{Host, Row, Sink, Source, Worker, grouped, run};
use tl_core::Result;
use tl_graph::{
    ComputeShape, Delivery::Iterator, Delivery::List, InputOrder, InvocationScope as Scope, OpKind,
    RankAssignment,
};
use tl_types::WorkVolume;

const ORDERS: [Row; 4] = [("A", 1), ("A", 2), ("B", 4), ("A", 3)];
const PAYMENTS: [Row; 3] = [("A", 10), ("C", 20), ("A", 30)];

fn ranks(count: u32) -> Scope {
    Scope::Ranks { count, assignment: RankAssignment::RoundRobinV1 }
}

#[test]
fn cogroup_iterators_advance_independently_and_one_sided_keys_get_a_call() -> Result<()> {
    let job = grouped(Scope::Keyed { keys: 1 }, &[(0, Iterator), (1, Iterator)], 7);
    for (order, polled) in
        [(["pos:0", "pos:1"], ["group:0", "group:1"]), (["pos:1", "pos:0"], ["group:1", "group:0"])]
    {
        let host = Host::new(&[&ORDERS, &PAYMENTS]);
        let (mut worker, mut sink) = (Worker::pulling(&order), Sink::default());
        assert_eq!(run(&job, &host, &mut worker, &mut sink)?, 3);
        assert_eq!(sink.rows(), ["A:1,2,3|10,30", "B:4|", "C:|20"], "{order:?}");
        // The first pull reads its own input to the end before the other
        // input is read past the page that named the first key.
        let last = |domain: &str| host.reads().iter().rposition(|read| read == domain).unwrap();
        assert!(last(polled[0]) < last(polled[1]), "{:?}", host.reads());
    }
    Ok(())
}

#[test]
fn a_call_that_returns_early_still_leaves_every_later_group_complete() -> Result<()> {
    let job = grouped(Scope::Keyed { keys: 1 }, &[(0, Iterator), (1, Iterator)], 7);
    let (mut worker, mut sink) = (Worker::pulling(&[]), Sink::default());
    assert_eq!(run(&job, &Host::new(&[&ORDERS, &PAYMENTS]), &mut worker, &mut sink)?, 3);
    assert_eq!(sink.rows(), ["A:|", "B:4|", "C:|20"]);
    Ok(())
}

#[test]
fn iterators_over_one_input_are_spooled_apart() -> Result<()> {
    for scope in [Scope::Keyed { keys: 1 }, ranks(1), Scope::Global] {
        let job = grouped(scope, &[(0, Iterator), (0, Iterator)], 4);
        for order in [["pos:0", "pos:1"], ["pos:1", "pos:0"]] {
            let (mut worker, mut sink) = (Worker::pulling(&order), Sink::default());
            run(&job, &Host::new(&[&ORDERS]), &mut worker, &mut sink)?;
            let expected: &[&str] = match scope {
                Scope::Keyed { .. } => &["A:1,2,3|1,2,3", "B:4|4"],
                _ => &["1,2,4,3|1,2,4,3"],
            };
            assert_eq!(sink.rows(), expected, "{scope:?} {order:?}");
        }
    }
    Ok(())
}

#[test]
fn a_host_without_a_spool_fails_only_when_rows_must_spill() -> Result<()> {
    let run = |args: &[_], order: &[&str]| {
        let mut host = Host::new(&[&ORDERS]);
        host.spools = false;
        let mut sink = Sink::default();
        let job = grouped(Scope::Keyed { keys: 1 }, args, 4);
        run(&job, &host, &mut Worker::pulling(order), &mut sink).map(|_| sink.rows())
    };
    assert_eq!(run(&[(0, Iterator)], &["pos:0"])?, ["A:1,2,3", "B:4"]);
    let error = run(&[(0, Iterator), (0, Iterator)], &["pos:0", "pos:1"]).unwrap_err();
    assert!(error.to_string().contains("no spool here"), "{error}");
    Ok(())
}

#[test]
fn an_open_producer_gives_the_same_groups_as_a_sealed_one() -> Result<()> {
    let mut job = grouped(Scope::Keyed { keys: 1 }, &[(0, List), (1, Iterator)], 7);
    let mut results = Vec::new();
    for live in [false, true] {
        if live {
            let parents = ["group:0", "group:1"].map(|slot| job.op.inputs[slot].node.clone());
            job.stage.volume = WorkVolume::Dynamic { blocked_by: parents.to_vec() };
        }
        let mut sink = Sink::default();
        run(&job, &Host::new(&[&ORDERS, &PAYMENTS]), &mut Worker::pulling(&["pos:1"]), &mut sink)?;
        results.push(sink.rows());
    }
    assert_eq!(results[0], ["A:1,2,3|10,30", "B:4|", "C:|20"]);
    assert_eq!(results[0], results[1]);
    Ok(())
}

#[test]
fn windows_and_ranks_cover_every_row_once() -> Result<()> {
    let cases: [(Scope, &[&str]); 4] = [
        (Scope::Window { keys: 0, count: 3 }, &["1,2,4", "3"]),
        (Scope::Window { keys: 1, count: 2 }, &["A:1,2", "A:3", "B:4"]),
        (ranks(2), &["1,4", "2,3"]),
        (ranks(6), &["1", "2", "4", "3", "", ""]),
    ];
    for (scope, expected) in cases {
        let job = grouped(scope, &[(0, List)], 4);
        let mut sink = Sink::default();
        let scopes = run(&job, &Host::new(&[&ORDERS]), &mut Worker::pulling(&[]), &mut sink)?;
        assert_eq!(sink.rows(), expected, "{scope:?}");
        assert_eq!(scopes, expected.len() as u64);
        // Only keyed scopes have an identity beyond their position.
        let named = if support::keys(scope) > 0 { expected.len() } else { 0 };
        assert_eq!(sink.groups().iter().flatten().count(), named, "{scope:?}");
    }
    Ok(())
}

#[test]
fn ready_order_moves_values_only_inside_their_scope() -> Result<()> {
    for (scope, expected) in [
        (Scope::Window { keys: 0, count: 2 }, ["2,1", "3,4"]),
        (Scope::Keyed { keys: 1 }, ["A:3,2,1", "B:4"]),
    ] {
        let mut job = grouped(scope, &[(0, List)], 4);
        let OpKind::Compute { call, .. } = &mut job.op.kind else { panic!() };
        call.order = InputOrder::Ready;
        let mut host = Host::new(&[&ORDERS]);
        host.order = Some(vec![3, 1, 0, 2]);
        let mut sink = Sink::default();
        run(&job, &host, &mut Worker::pulling(&[]), &mut sink)?;
        assert_eq!(sink.rows(), expected, "{scope:?}");
    }
    Ok(())
}

#[test]
fn a_group_task_must_match_its_sealed_length_and_shape() {
    let scope = Scope::Keyed { keys: 1 };
    let source: &[Source] = &[&ORDERS];
    for rows in [3, 5] {
        let job = grouped(scope, &[(0, List)], rows);
        let run = run(&job, &Host::new(source), &mut Worker::pulling(&[]), &mut Sink::default());
        assert!(run.is_err(), "{rows} assigned rows");
    }
    let mut job = grouped(scope, &[(0, List)], 4);
    let OpKind::Compute { shape, .. } = &mut job.op.kind else { panic!() };
    *shape = ComputeShape::Map1To1;
    assert!(run(&job, &Host::new(source), &mut Worker::pulling(&[]), &mut Sink::default()).is_err());
}

#[test]
fn a_worker_cannot_answer_for_another_group() {
    let job = grouped(Scope::Keyed { keys: 1 }, &[(0, List)], 4);
    let mut worker = Worker { forged: Some("B".into()), ..Worker::pulling(&[]) };
    let error = run(&job, &Host::new(&[&ORDERS]), &mut worker, &mut Sink::default()).unwrap_err();
    assert!(error.to_string().contains("wrong worker group key"), "{error}");
}
