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
async fn a_live_edge_takes_its_next_message_once_the_drivers_took_the_last_ones_events() {
    let ((tx, rx), (out, mut events)) = (mpsc::channel(8), mpsc::channel(8));
    let live = live::Live { rx, writers: vec![GenId(1)], ordered: false, marks: false };
    tokio::spawn(merge::follow(vec![(TableId(1), None, live::Edge::new(live, None, false))], out, None));
    let batch = |p: i64| Ok((GenId(1), Msg::Rows { batch: rows(&["r"], &[p]), file: FileId(9) }));
    for p in 0..3 {
        tx.send(batch(p)).await.unwrap();
    }
    let all_taken = async || {
        while tx.capacity() < 8 {
            tokio::task::yield_now().await;
        }
    };
    // Nobody takes the events: one message goes on, the rest stay in the inbox (with their credit).
    let short = std::time::Duration::from_millis(300);
    assert!(tokio::time::timeout(short, all_taken()).await.is_err(), "it waits for the drivers");
    let mut seen = vec![];
    while seen.len() < 3 {
        let Some(Ok(ev)) = events.recv().await else { panic!("the edge ended") };
        seen.extend(pos_values(ev.msg.batch().unwrap()["_pos"].as_ref()));
    }
    assert_eq!(seen, [0, 1, 2], "taken, the next ones go on in order");
}

/// The positions the merge releases up to its failure, and that failure; `None`: it ended.
async fn until_failed(
    events: &mut mpsc::Receiver<Result<crate::engine::Event>>,
) -> (Vec<i64>, Option<String>) {
    let mut seen = vec![];
    while let Ok(Some(ev)) = tokio::time::timeout(std::time::Duration::from_secs(5), events.recv()).await {
        match ev.map(|e| e.msg) {
            Ok(Msg::Rows { batch, .. }) => seen.extend(pos_values(batch["_pos"].as_ref())),
            Ok(Msg::Mark(Mark::End)) => return (seen, None),
            Ok(_) => {}
            Err(e) => return (seen, Some(e.to_string())),
        }
    }
    panic!("the merge neither ended nor failed: {seen:?}")
}

#[tokio::test]
async fn a_live_edge_that_broke_or_never_opened_fails_its_lease_never_ends_it() {
    let ended =
        |w: u64, outcome| Msg::Ended(fg_model::wire::Ended { generation: GenId(w), last: vec![], outcome });
    let batch = |p: &[i64]| Msg::Rows { batch: rows(&vec!["r"; p.len()], p), file: FileId(9) };
    let push = |w: u64| Msg::Push(fg_model::wire::Push { table: TableId(1), writer: GenId(w) });
    let broke = fg_model::wire::Outcome::Failed(Error::Transient("cut".into()).failure());
    for never_opened in [true, false] {
        let ((tx, rx), (out, mut events)) = (mpsc::channel(16), mpsc::channel(16));
        let live = live::Live { rx, writers: vec![GenId(1)], ordered: true, marks: false };
        tokio::spawn(merge::follow(vec![(TableId(1), None, live::Edge::new(live, None, false))], out, None));
        // Writer 3 was granted after this lease: the coordinator announces it. Writer 1's edge opens.
        tx.send(Ok((GenId(3), push(3)))).await.unwrap();
        tx.send(Ok((GenId(1), Msg::Mark(Mark::Advanced(Pos(vec![])))))).await.unwrap();
        tx.send(Ok((GenId(1), batch(&[1])))).await.unwrap();
        // The coordinator's end of writer 1 overtakes its edge: an opened edge ends by its own End.
        tx.send(Ok((GenId(1), ended(1, fg_model::wire::Outcome::Done)))).await.unwrap();
        tx.send(Ok((GenId(1), batch(&[2])))).await.unwrap();
        tx.send(Ok((GenId(1), Msg::Mark(Mark::End)))).await.unwrap();
        assert_eq!(released(&mut events, 100).await, (vec![], false), "writer 3 may still send below 1");
        if never_opened {
            // Writer 3 ended, its edge never opened here: its rows went to nobody.
            tx.send(Ok((GenId(3), ended(3, fg_model::wire::Outcome::Done)))).await.unwrap();
        } else {
            tx.send(Ok((GenId(3), Msg::Mark(Mark::Advanced(Pos(vec![])))))).await.unwrap();
            tx.send(Ok((GenId(3), ended(3, broke.clone())))).await.unwrap(); // `serve::edge` on a break
        }
        let (seen, failed) = until_failed(&mut events).await;
        assert!(seen.is_empty(), "no row passes a writer that lost rows: {seen:?}");
        assert!(failed.is_some_and(|e| e.contains("lost rows")), "the lease fails Gone, never ends");
    }
}

#[tokio::test]
async fn a_live_input_never_holds_its_writers_back_and_spills_past_its_credit() {
    let dir = tempfile::tempdir().unwrap();
    let (tx, rx) = mpsc::channel(1);
    let (a, b) = (TableId(1), TableId(2));
    let mut outs = crate::feed::inbox::spool(rx, &[(a, false), (b, false)], dir.path(), 1024);
    let batch = |p: i64| Msg::Rows { batch: rows(&["r"], &[p]), file: FileId(9) };
    // Nobody reads yet: 200 rows of a still go in at once, past the 1 KiB credit.
    let sent = async {
        for p in 0..200 {
            tx.send((GenId(5), Some(a), batch(p), None)).await.unwrap();
        }
        tx.send((GenId(5), None, Msg::Mark(Mark::End), None)).await.unwrap();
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

#[tokio::test]
async fn a_lone_in_order_input_of_one_writer_holds_its_edge_credit_until_its_rows_are_taken() {
    let dir = tempfile::tempdir().unwrap();
    let (tx, rx) = mpsc::channel(1);
    let a = TableId(1);
    let mut outs = crate::feed::inbox::spool(rx, &[(a, true)], dir.path(), 1024); // past 1 KiB, others spill
    let (writer, reader) = fg_link::pair(fg_link::Carrier::Mem(Default::default())).await.unwrap();
    let edge = writer.open("edge").await.unwrap();
    let batch = |p: i64| Msg::Rows { batch: rows(&["r"], &[p]), file: FileId(9) };
    edge.send(batch(0)).await.unwrap();
    let (theirs, full) = (reader.accept().await.unwrap(), edge.credit());
    // The edge's reader (`serve::edge`) passes each message on with its credit owed.
    let forward = tokio::spawn(async move {
        while let Ok(Some((msg, owed))) = theirs.recv_owed().await {
            tx.send((GenId(5), Some(a), msg, Some(owed))).await.unwrap();
        }
    });
    // Nobody reads the input: an Ended still goes in, and the rows' credit stays spent.
    for p in 1..20 {
        edge.send(batch(p)).await.unwrap();
    }
    let mut a_rx = outs.remove(&a).unwrap();
    let ten = std::time::Duration::from_secs(10);
    let first = tokio::time::timeout(ten, a_rx.recv()).await.unwrap().unwrap().unwrap();
    assert!(matches!(first.1, Msg::Rows { .. }));
    let full_again = async {
        while edge.credit() < full {
            tokio::task::yield_now().await;
        }
    };
    let held = tokio::time::timeout(std::time::Duration::from_millis(300), full_again).await;
    assert!(held.is_err(), "the rows the input holds keep their credit, past its memory budget too");
    // Read, they give it back, and every row comes out in order.
    let mut seen = vec![0];
    let read = async {
        while seen.len() < 20 {
            if let Some(Ok((_, Msg::Rows { batch, .. }))) = a_rx.recv().await {
                seen.extend(pos_values(batch["_pos"].as_ref()));
            }
        }
    };
    tokio::time::timeout(ten, read).await.unwrap();
    assert_eq!(seen, (0..20).collect::<Vec<_>>(), "as they are taken, in order");
    let back = async {
        while edge.credit() < fg_link::STREAM_CREDIT {
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(ten, back).await.expect("taken, the credit comes back");
    drop((edge, forward));
}

#[test]
fn an_in_order_input_holds_its_writer_whichever_lease_was_granted_first() {
    let skip = Default::default();
    let input = super::super::Input {
        table: TableId(1),
        ordered: true,
        columns: None,
        skip,
        cursor: None,
        voids: vec![],
    };
    let listed = |n: u64| fg_model::lease::LiveInput {
        table: TableId(1),
        ordered: true,
        producers: (0..n).map(|g| (GenId(g), String::new())).collect(),
    };
    // A reader granted before its writer lists no producer: the writer comes later by `Push`.
    assert_eq!(lone(&(&input, &listed(0))), (TableId(1), true), "granted first, it holds");
    assert_eq!(lone(&(&input, &listed(1))), (TableId(1), true), "granted after its writer");
    assert_eq!(lone(&(&input, &listed(2))), (TableId(1), false), "several writers: it spills");
}

#[tokio::test]
async fn a_held_input_never_stalls_the_messages_of_the_coordinator() {
    let dir = tempfile::tempdir().unwrap();
    let (tx, rx) = mpsc::channel(1);
    let a = TableId(1);
    let _outs = crate::feed::inbox::spool(rx, &[(a, true)], dir.path(), fg_link::STREAM_CREDIT as usize);
    let batch = |p: i64| Msg::Rows { batch: rows(&["r"], &[p]), file: FileId(9) };
    // Nobody reads the held input; its writer's rows and then a coordinator message all go in.
    let sent = async {
        for p in 0..20 {
            tx.send((GenId(5), Some(a), batch(p), None)).await.unwrap();
        }
        tx.send((GenId(6), None, Msg::Mark(Mark::End), None)).await.unwrap();
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), sent).await.expect("the router never stalls");
}

#[tokio::test]
async fn a_row_and_its_cell_from_two_writers_at_one_position_go_as_one_row() {
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, cast::AsArray, types::Int64Type};
    use std::sync::Arc;
    let ((tx, rx), (out, mut events)) = (mpsc::channel(16), mpsc::channel(16));
    let live = live::Live { rx, writers: vec![GenId(1), GenId(2)], ordered: true, marks: true };
    tokio::spawn(merge::follow(vec![(TableId(1), None, live::Edge::new(live, None, false))], out, None));
    // Writer 1 adds rows a, b with no cell yet; writer 2 computes their `x`, at the same positions.
    let pos = rows(&["a", "b"], &[1, 2])["_pos"].clone();
    let id: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
    let (none, x): (ArrayRef, ArrayRef) =
        (Arc::new(Int64Array::from(vec![None, None])), Arc::new(Int64Array::from(vec![10, 20])));
    let added = RecordBatch::try_from_iter([("_id", id), ("_pos", pos.clone()), ("x", none)]).unwrap();
    let cells = RecordBatch::try_from_iter([("_pos", pos), ("x", x)]).unwrap();
    tx.send(Ok((GenId(1), Msg::Rows { batch: added, file: FileId(9) }))).await.unwrap();
    tx.send(Ok((GenId(2), Msg::Rows { batch: cells, file: FileId(8) }))).await.unwrap();
    for w in [1, 2] {
        tx.send(Ok((GenId(w), Msg::Mark(Mark::End)))).await.unwrap();
    }
    let mut got = vec![];
    while let Some(ev) = events.recv().await {
        match ev.unwrap().msg {
            Msg::Rows { batch, .. } => {
                let ids: Vec<Option<String>> = match batch.column_by_name("_id") {
                    Some(c) => c.as_string::<i32>().iter().map(|v| v.map(String::from)).collect(),
                    None => vec![None; batch.num_rows()],
                };
                got.extend(ids.into_iter().zip(batch["x"].as_primitive::<Int64Type>().iter()));
            }
            Msg::Mark(Mark::End) => break,
            _ => {}
        }
    }
    let want = vec![(Some("a".to_string()), Some(10)), (Some("b".to_string()), Some(20))];
    assert_eq!(got, want, "one row per position, with the cell its other writer sent");
}

#[tokio::test]
async fn a_fenced_writer_is_dropped_and_its_relet_alone_ends_the_edge() {
    let ((tx, rx), (out, mut events)) = (mpsc::channel(16), mpsc::channel(16));
    let live = live::Live { rx, writers: vec![GenId(1)], ordered: true, marks: true };
    tokio::spawn(merge::follow(vec![(TableId(1), None, live::Edge::new(live, None, false))], out, None));
    let batch = |p: &[i64]| Msg::Rows { batch: rows(&vec!["r"; p.len()], p), file: FileId(9) };
    let fence = Msg::Fence(fg_model::lease::Fence { generation: GenId(1), frontier: Some(vec![]) });
    // Writer 2 relets writer 1's region; writer 1's edge opened and then its node went silent.
    tx.send(Ok((GenId(2), Msg::Push(fg_model::wire::Push { table: TableId(1), writer: GenId(2) }))))
        .await
        .unwrap();
    tx.send(Ok((GenId(1), batch(&[1, 2])))).await.unwrap();
    tx.send(Ok((GenId(1), fence))).await.unwrap();
    tx.send(Ok((GenId(1), batch(&[5])))).await.unwrap(); // the zombie's late rows go nowhere
    tx.send(Ok((GenId(2), batch(&[1, 2, 3])))).await.unwrap();
    tx.send(Ok((GenId(2), Msg::Mark(Mark::End)))).await.unwrap();
    assert_eq!(released(&mut events, 2000).await, (vec![1, 2, 3], true), "the relet's rows, once each");
}

#[tokio::test]
async fn committed_rows_a_writer_passed_go_while_it_holds_a_later_one() {
    // A writer computing the cells of committed rows a@1, b@2 sends a's and holds b's (a slow
    // call): a goes on now, b waits for its cell.
    let (_s, store, lease) = super::super::tests::committed(&["t"]).await;
    let op = fg_logic::ir::OpSpec::new("f", fg_model::ids::Key([7; 16]), "t", "f");
    let column = crate::engine::tests::column(
        crate::stages::Stage::new("y", op, vec!["x".into()]),
        vec![],
        store.clone(),
    );
    let cell = crate::cell::Cell::new(lease.table, vec![column], &Default::default());
    let drivers: Vec<Box<dyn crate::engine::Driver>> = vec![Box::new(cell)];
    let (live, input) = mpsc::channel(8);
    let (mut events, _) =
        super::super::feed(store, &lease, &drivers, (input, false, None), _s.dir.path()).unwrap();
    let a = Msg::Rows { batch: rows(&["a"], &[1]), file: FileId(17) };
    live.send((GenId(5), Some(lease.table), a, None)).await.unwrap();
    let first = tokio::time::timeout(std::time::Duration::from_secs(5), events.recv()).await;
    let Msg::Rows { batch, .. } = first.expect("a goes while b's cell is held").unwrap().unwrap().msg else {
        panic!("rows first")
    };
    assert_eq!(pos_values(batch.column_by_name("_pos").unwrap().as_ref()), [1]);
    drop(live);
}
