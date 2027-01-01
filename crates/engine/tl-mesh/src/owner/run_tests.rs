use serde::Deserialize;
use serde::de::value::{Error as Invalid, StrDeserializer};

use super::*;

fn unit(partition: u32) -> WorkUnit {
    // The crate of `PersistMode` is not a dependency.
    let persist = Deserialize::deserialize(StrDeserializer::<Invalid>::new("Stored")).unwrap();
    WorkUnit {
        run_id: "run".into(),
        stage: "map".into(),
        node: Default::default(),
        partition,
        attempt: 0,
        unit_key: Default::default(),
        persist,
        inputs: Vec::new(),
        selected_parents: None,
        prefer_peers: Vec::new(),
    }
}

#[test]
fn a_refused_unit_does_not_hide_an_exhausted_one() {
    let mut run = Run::new(RunRecord { run_id: "run".into(), ..RunRecord::default() });
    run.enqueue(vec![unit(0), unit(1)], 10).unwrap();
    run.queue.clear();
    run.assign("a", &unit(0));
    run.assign("b", &unit(1));
    run.lose("a");
    assert!(run.exhausted(2).is_none());
    run.take_back("b", unit(1), true);
    assert_eq!(
        run.queue.lanes().flat_map(|(_, units)| units).map(|unit| unit.attempt).collect::<Vec<_>>(),
        [0, 1]
    );
    assert_eq!(run.exhausted(1).map(|(unit, _)| unit.partition), Some(0), "it is second in the queue");
}

#[test]
fn a_unit_gets_all_its_attempts_whatever_number_the_first_has() {
    for first in [0, 1] {
        let mut run = Run::new(RunRecord { run_id: "run".into(), ..RunRecord::default() });
        run.enqueue(vec![WorkUnit { attempt: first, ..unit(0) }], 10).unwrap();
        for tries in 1..=8 {
            let next = run.queue.take(0).unwrap();
            assert!(run.exhausted(8).is_none(), "attempt {tries} still runs");
            run.assign("a", &next);
            run.lose("a");
        }
        assert_eq!(run.exhausted(8).map(|(_, tried)| tried), Some(8));
    }
}

#[test]
fn a_stall_is_reported_again_after_work_moved() {
    let mut run = Run::new(RunRecord { run_id: "run".into(), ..RunRecord::default() });
    run.enqueue(vec![unit(0)], 10).unwrap();
    assert!(run.stall(Duration::ZERO).is_some() && run.stall(Duration::ZERO).is_none());
    run.assign("a", &unit(0));
    run.lose("a");
    assert!(run.stall(Duration::ZERO).is_some());
    run.stop(RunStatus::Failed);
    assert!(run.stall(Duration::ZERO).is_none());
}

#[test]
fn a_stage_that_was_given_up_hands_out_nothing_more_and_frees_its_peers() {
    let mut run = Run::new(RunRecord { run_id: "run".into(), ..RunRecord::default() });
    let limit = Arc::new(tokio::sync::Semaphore::new(4));
    run.permits.limit(limit.clone());
    run.enqueue((0..5).map(unit).collect(), 10).unwrap();
    for peer in ["reports", "fails", "refuses", "leaves"] {
        assert!(run.permits.obtain());
        let next = run.queue.take(0).unwrap();
        run.assign(peer, &next);
    }
    run.seal("map");
    assert!(run.queue.is_empty());
    assert_eq!(limit.available_permits(), 0, "the peers still work");
    let receipt = PackReceipt {
        run_id: "run".into(),
        stage: "map".into(),
        partition: 0,
        attempt: 0,
        pack_id: 1,
        scope: "main".into(),
        extents: Vec::new(),
        rows: 0,
        parent_offsets: Vec::new(),
        union_routes: Default::default(),
        durable: true,
        blocks: Vec::new(),
        details: Default::default(),
    };
    run.accept(Some("fails"), receipt.clone()).unwrap();
    assert_eq!(limit.available_permits(), 0, "another peer has this unit");
    run.accept(Some("reports"), receipt).unwrap();
    assert!(run.take_back("fails", unit(1), false) && run.take_back("refuses", unit(2), true));
    assert!(run.lose("leaves").is_empty());
    assert!(run.queue.is_empty() && run.in_flight.is_empty() && run.exhausted(0).is_none());
    assert_eq!(limit.available_permits(), 4);
}
