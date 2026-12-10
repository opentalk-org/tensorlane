use super::*;
use fg_model::ids::Key;
use fg_model::wire::{CellFile, Round};

/// Part `seq` of stream `(g, t)` providing cell runs `files`.
pub(crate) fn part(g: u64, t: u64, seq: u64, files: &[u64]) -> Part {
    let cell = |id: &u64| {
        let (id, fragment, op_key) = (FileId(*id), FileId(1), Key([1; 16]));
        let ty = arrow_schema::Field::new("y", arrow_schema::DataType::Int64, true);
        let (column, value_type) = ("y".into(), serde_json::to_string(&ty).unwrap());
        CellFile { id, fragment, column, op_key, value_type, rows: 1, size: 10, ..Default::default() }
    };
    let (generation, table, voids, deps, round) = (GenId(g), TableId(t), vec![], vec![], Round::Interval);
    let cells = files.iter().map(cell).collect();
    Part { generation, table, seq, cells, voids, deps, round, ..Default::default() }
}

fn intake() -> Intake {
    let (mut i, mut ids) = (Intake::default(), IdGrant::default());
    ids.push(16..32);
    i.lease(GenId(1), JobId(1), ids);
    i
}

#[test]
fn committed_resend_is_answered_before_the_gen_check() {
    let mut i = intake();
    for seq in [1, 2] {
        assert_eq!(i.accept(part(1, 7, seq, &[15 + seq])), Ok(Answer::Queued));
    }
    i.committed(GenId(1), TableId(7), 2, &[FileId(16), FileId(17)]);
    i.fence(GenId(1));
    // The node lost the ack and resends: it gets the committed answer, though its gen is fenced.
    assert_eq!(i.accept(part(1, 7, 2, &[17])), Ok(Answer::Committed(2)));
    assert_eq!(i.accept(part(1, 7, 1, &[16])), Ok(Answer::Committed(2)));
}

#[test]
fn late_parts_of_a_fenced_gen_are_refused() {
    let mut i = intake();
    assert_eq!(i.accept(part(1, 7, 1, &[16])), Ok(Answer::Queued));
    i.fence(GenId(1));
    assert_eq!(i.accept(part(1, 7, 1, &[16])), Ok(Answer::Queued), "received before the fence");
    assert_eq!(i.accept(part(1, 7, 2, &[17])), Err(Refusal::Fenced(GenId(1))));
    assert_eq!(i.accept(part(1, 8, 1, &[18])), Err(Refusal::Fenced(GenId(1))));
    assert_eq!(i.accept(part(2, 7, 1, &[40])), Err(Refusal::Unknown(GenId(2))));
    let mut i = intake();
    assert_eq!(i.accept(part(1, 7, 2, &[16])), Err(Refusal::Gap { seq: 2, next: 1 }));
}

#[test]
fn acks_are_cumulative_with_id_refills() {
    let mut i = intake();
    for seq in 1..=3 {
        i.accept(part(1, 7, seq, &[15 + seq])).unwrap();
    }
    let ack = i.committed(GenId(1), TableId(7), 3, &[FileId(16), FileId(17), FileId(18)]);
    assert_eq!(ack, Ack { seq: 3, refill: false }, "one ack for three parts");
    i.accept(part(1, 7, 4, &[24])).unwrap();
    let ack = i.committed(GenId(1), TableId(7), 4, &[FileId(24)]);
    assert_eq!(ack, Ack { seq: 4, refill: true }, "half of 16..32 is used");
    i.refilled(GenId(1), 32..64);
    i.accept(part(1, 7, 5, &[25])).unwrap();
    assert!(!i.committed(GenId(1), TableId(7), 5, &[FileId(25)]).refill);
}

#[test]
fn a_rewound_stream_takes_its_parts_again() {
    // A round's commit found a retired pack: the stream takes parts again from the first refused one.
    let mut i = intake();
    for seq in [1, 2, 3] {
        assert_eq!(i.accept(part(1, 7, seq, &[15 + seq])), Ok(Answer::Queued));
    }
    assert_eq!(i.rewind((GenId(1), TableId(7)), 2), [2, 3], "queued parts from 2 are dropped");
    assert_eq!(i.accept(part(1, 7, 3, &[18])), Err(Refusal::Gap { seq: 3, next: 2 }));
    assert_eq!(i.accept(part(1, 7, 2, &[17])), Ok(Answer::Queued));
    assert_eq!(i.received(GenId(1)), [(TableId(7), 2)].into());
}

#[test]
fn a_gen_with_a_part_in_a_round_is_not_drained_until_the_round_settles() {
    // R1-1: a stop or relet ends the gen at once (`end` with no last seqs) while a round holds its part.
    let mut i = intake();
    assert_eq!(i.accept(part(1, 7, 1, &[16])), Ok(Answer::Queued));
    let taken = i.take((GenId(1), TableId(7)), 1);
    i.end(GenId(1), BTreeMap::new());
    assert_eq!(i.drained(), [], "the round still holds a part of gen 1");
    i.committed(GenId(1), TableId(7), taken[0].part.seq, &[FileId(16)]);
    i.settle((GenId(1), TableId(7)));
    assert_eq!(i.drained(), [(GenId(1), JobId(1), vec![TableId(7)])], "with the table it published to");
}

#[test]
fn a_chained_round_that_settles_late_never_lowers_the_committed_seq() {
    // Two chained rounds take parts 1 and 2 of one stream; the later one's commit settles first.
    let mut i = intake();
    for seq in [1, 2] {
        assert_eq!(i.accept(part(1, 7, seq, &[15 + seq])), Ok(Answer::Queued));
    }
    let (first, second) = (i.take((GenId(1), TableId(7)), 1), i.take((GenId(1), TableId(7)), 1));
    i.end(GenId(1), [(TableId(7), 2)].into());
    i.committed(GenId(1), TableId(7), second[0].part.seq, &[FileId(17)]);
    let ack = i.committed(GenId(1), TableId(7), first[0].part.seq, &[FileId(16)]);
    assert_eq!(ack.seq, 2, "acks stay cumulative");
    (0..2).for_each(|_| i.settle((GenId(1), TableId(7))));
    assert_eq!(i.drained(), [(GenId(1), JobId(1), vec![TableId(7)])], "committed to its last seq");
}

#[test]
fn a_job_ends_in_the_round_that_takes_its_final_parts() {
    // The node sends `Ended` only after its parts are acked: the round must see the end in the parts,
    // and must take a lease's final parts together (an empty sibling's may arrive last).
    let mut i = intake();
    let last = |t: u64, seq: u64, files: &[u64]| Part { last: Some(2), ..part(1, t, seq, files) };
    assert_eq!(i.accept(part(1, 7, 1, &[16])), Ok(Answer::Queued));
    assert_eq!(i.accept(last(7, 2, &[17])), Ok(Answer::Queued));
    assert!(i.holds((GenId(1), TableId(7))), "its sibling's final part is still to come");
    assert!(!i.holds((GenId(1), TableId(8))));
    assert_eq!(i.accept(last(8, 1, &[])), Ok(Answer::Queued));
    assert!(!i.holds((GenId(1), TableId(7))), "every final part is in");
    let kept = |seqs: &[(u64, u64)]| seqs.iter().map(|&(t, s)| ((GenId(1), TableId(t)), s)).collect();
    i.take((GenId(1), TableId(7)), 2);
    i.take((GenId(1), TableId(8)), 1);
    assert_eq!(i.ends(JobId(1), &kept(&[(7, 2), (8, 1)])), Some(1), "every stream sent its final part");
    let mut i = intake();
    assert_eq!(i.accept(last(7, 1, &[16])), Ok(Answer::Queued));
    i.take((GenId(1), TableId(7)), 1);
    assert_eq!(i.ends(JobId(1), &kept(&[(7, 1)])), None, "one of two final parts");
}

#[test]
fn a_rank_groups_final_parts_wait_for_every_rank() {
    // Ranks spread over nodes are one lease each; the group's output becomes visible at once.
    let mut i = intake();
    let mut ids = IdGrant::default();
    ids.push(32..48);
    i.lease(GenId(2), JobId(1), ids);
    i.group(&[GenId(1), GenId(2)]);
    let last = |g: u64, files: &[u64]| Part { last: Some(1), ..part(g, 7, 1, files) };
    assert_eq!(i.accept(last(1, &[16])), Ok(Answer::Queued));
    assert!(i.holds((GenId(1), TableId(7))), "rank 1 has not ended");
    assert_eq!(i.accept(last(2, &[32])), Ok(Answer::Queued));
    let flight = crate::round::Flight::default();
    assert_eq!(crate::round::closure(&i, &flight).len(), 2, "one round takes both ranks' parts");
}

#[tokio::test]
async fn a_failed_id_refill_is_asked_again_on_the_next_ack() {
    // lib.rs `refill` swallowed a catalog error as an empty block, after which every block was empty.
    let (c, s) = crate::leases::tests::coordinator().await;
    let rpc =
        fg_model::wire::Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false };
    let fg_model::wire::Reply::Write(w) = c.control(rpc, vec![]).await.unwrap().reply else { panic!() };
    crate::leases::tests::on_catalog(&s, &crate::leases::tests::break_sql("counters")).await;
    // File ids come from an in-memory chunk: the catalog is read once it runs out.
    let mut failed = false;
    for _ in 0..crate::blocks::FILES {
        failed = c.0.refill(w.generation).await.is_empty();
        if failed {
            break;
        }
    }
    assert!(failed, "no block while the catalog fails");
    crate::leases::tests::on_catalog(&s, "DROP TRIGGER no_counters").await;
    let ids = c.0.refill(w.generation).await;
    assert!(!ids.is_empty(), "the next ack gets the block it asked for");
}
