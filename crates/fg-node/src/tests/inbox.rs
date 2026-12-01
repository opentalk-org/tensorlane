use super::super::tests::{pos_values, released, rows};
use super::super::{live, merge};
use super::*;
use fg_model::ids::FileId;

#[tokio::test]
async fn live_rows_of_several_writers_merge_by_pos_and_end_after_every_writer() {
    let ((tx, rx), (out, mut events)) = (mpsc::channel(16), mpsc::channel(16));
    let live = live::Live { rx, writers: vec![GenId(1), GenId(2)], ordered: true, marks: true };
    let edge = live::Edge::new(live, None, false);
    tokio::spawn(merge::follow(vec![(TableId(1), None, edge)], out, None));
    let batch = |p: &[i64]| Msg::Rows { batch: rows(&vec!["r"; p.len()], p), file: FileId(9) };
    tx.send(Ok((GenId(1), batch(&[1, 3])))).await.unwrap();
    tx.send(Ok((GenId(2), batch(&[2, 4])))).await.unwrap();
    assert_eq!(
        released(&mut events, 100).await,
        (vec![1, 2, 3], false),
        "4 waits: writer 1 may still send it"
    );
    tx.send(Ok((GenId(1), Msg::Mark(Mark::Advanced(Pos(vec![5])))))).await.unwrap();
    assert_eq!(released(&mut events, 100).await, (vec![4], false), "writer 1 sends nothing below 5");
    tx.send(Ok((GenId(1), Msg::Mark(Mark::End)))).await.unwrap();
    assert_eq!(released(&mut events, 100).await, (vec![], false), "writer 2 has not ended");
    tx.send(Ok((GenId(2), Msg::Mark(Mark::End)))).await.unwrap();
    assert_eq!(released(&mut events, 2000).await, (vec![], true), "every writer ended");
}

#[tokio::test]
async fn an_arrival_order_input_ends_after_every_writer() {
    let ((tx, rx), (out, mut events)) = (mpsc::channel(16), mpsc::channel(16));
    let live = live::Live { rx, writers: vec![GenId(1)], ordered: false, marks: false };
    let edge = live::Edge::new(live, None, false);
    tokio::spawn(merge::follow(vec![(TableId(1), None, edge)], out, None));
    let batch = |p: &[i64]| Msg::Rows { batch: rows(&vec!["r"; p.len()], p), file: FileId(9) };
    tx.send(Ok((GenId(1), batch(&[5])))).await.unwrap();
    // A writer the lease did not list joins on its first message.
    tx.send(Ok((GenId(3), batch(&[1])))).await.unwrap();
    tx.send(Ok((GenId(1), Msg::Mark(Mark::End)))).await.unwrap();
    assert_eq!(released(&mut events, 100).await, (vec![5, 1], false), "arrival order; writer 3 is open");
    tx.send(Ok((GenId(3), Msg::Mark(Mark::End)))).await.unwrap();
    assert_eq!(released(&mut events, 2000).await, (vec![], true));
}

#[tokio::test]
async fn a_live_edge_waits_for_announced_writers_and_ends_opened_ones_by_their_own_end() {
    let ((tx, rx), (out, mut events)) = (mpsc::channel(16), mpsc::channel(16));
    let live = live::Live { rx, writers: vec![GenId(1)], ordered: true, marks: false };
    let edge = live::Edge::new(live, None, false);
    tokio::spawn(merge::follow(vec![(TableId(1), None, edge)], out, None));
    let batch = |p: &[i64]| Msg::Rows { batch: rows(&vec!["r"; p.len()], p), file: FileId(9) };
    let push = |w: u64| Msg::Push(fg_model::wire::Push { table: TableId(1), writer: GenId(w) });
    let ended = |w: u64| {
        Msg::Ended(fg_model::wire::Ended {
            generation: GenId(w),
            last: vec![],
            outcome: fg_model::wire::Outcome::Done,
        })
    };
    // Writer 3 was granted after this lease: the coordinator announces it. Writer 1's edge opens.
    tx.send(Ok((GenId(3), push(3)))).await.unwrap();
    tx.send(Ok((GenId(1), Msg::Mark(Mark::Advanced(Pos(vec![])))))).await.unwrap();
    tx.send(Ok((GenId(1), batch(&[1])))).await.unwrap();
    // The coordinator's end of writer 1 overtakes its edge: an opened edge ends by its own End.
    tx.send(Ok((GenId(1), ended(1)))).await.unwrap();
    tx.send(Ok((GenId(1), batch(&[2])))).await.unwrap();
    tx.send(Ok((GenId(1), Msg::Mark(Mark::End)))).await.unwrap();
    assert_eq!(released(&mut events, 100).await, (vec![], false), "writer 3 may still send below 1");
    // Writer 3's edge never opened here: the coordinator's end ends it.
    tx.send(Ok((GenId(3), ended(3)))).await.unwrap();
    assert_eq!(released(&mut events, 2000).await, (vec![1, 2], true));
}

#[tokio::test]
async fn a_live_input_never_holds_its_writers_back_and_spills_past_its_credit() {
    let dir = tempfile::tempdir().unwrap();
    let (tx, rx) = mpsc::channel(1);
    let (a, b) = (TableId(1), TableId(2));
    let mut outs = crate::feed::inbox::spool(rx, &[a, b], dir.path(), 1024);
    let batch = |p: i64| Msg::Rows { batch: rows(&["r"], &[p]), file: FileId(9) };
    // Nobody reads yet: 200 rows of a still go in at once, past the 1 KiB credit.
    let sent = async {
        for p in 0..200 {
            tx.send((GenId(5), Some(a), batch(p))).await.unwrap();
        }
        tx.send((GenId(5), None, Msg::Mark(Mark::End))).await.unwrap();
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), sent)
        .await
        .expect("the writer is never held back");
    assert!(dir.path().join("live-1.spill").exists(), "past the credit, rows spill");
    drop(tx);
    let mut seen = vec![];
    let mut a_rx = outs.remove(&a).unwrap();
    while let Some(m) = a_rx.recv().await {
        match m.unwrap() {
            (GenId(5), Msg::Rows { batch, .. }) => seen.extend(pos_values(batch["_pos"].as_ref())),
            (_, msg) => assert_eq!(msg, Msg::Mark(Mark::End)),
        }
    }
    assert_eq!(seen, (0..200).collect::<Vec<_>>(), "in order, from memory then the spill");
    let b_rx = &mut outs.get_mut(&b).unwrap();
    assert!(
        matches!(b_rx.recv().await, Some(Ok((GenId(5), Msg::Mark(Mark::End))))),
        "an Ended reaches every input"
    );
    assert!(!dir.path().join("live-1.spill").exists(), "read back whole, the spill goes");
}
