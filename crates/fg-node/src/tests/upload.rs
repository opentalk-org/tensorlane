use super::*;
use arrow_array::{ArrayRef, RecordBatch, StringArray};
use fg_link::Stream;
use fg_model::ids::{GenId, Key, Pos, TableId};
use fg_model::wire::Msg;
use fg_model::wire::Round;
use fg_model::wire::{Follower, LinkRecord};
use fg_store::objstore::Store;
use futures::FutureExt;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

#[tokio::test]
async fn upload_window_is_the_outbox() {
    let window = Window::new(100);
    let outbox = Outbox::new(window.clone(), 1..3);
    let first = outbox.try_hold(60).expect("room");
    assert_eq!(window.depth(), 0.6, "the depth is the share held");
    assert_eq!(outbox.round(), Round::Interval);
    // The second file does not fit: the part holding the first asks for a round now.
    assert!(outbox.try_hold(60).is_none());
    assert_eq!(outbox.round(), Round::Now);
    outbox.sent(1, vec![first]);
    let waiting = window.hold(60);
    tokio::pin!(waiting);
    assert!((&mut waiting).now_or_never().is_none(), "bytes stay held until the ack");
    // There is no second queue: the ack of part 1 is what frees the bytes.
    outbox.ack(1, 0..0);
    let second = waiting.await;
    assert_eq!(outbox.acked(), 1);
    outbox.sent(2, vec![second]);
    outbox.ack(2, 0..0);
    assert_eq!(outbox.round(), Round::Interval);
    // A file over the whole window holds all of it rather than waiting forever.
    drop(window.try_hold(1000).expect("clamped to the budget"));
}

#[tokio::test]
async fn ids_come_from_the_block_and_refill_on_acks() {
    let outbox = Outbox::new(Window::new(100), 1..3);
    assert_eq!(outbox.try_id(), Some(FileId(1)));
    assert_eq!(outbox.try_id(), Some(FileId(2)));
    assert_eq!(outbox.try_id(), None, "the block is used up");
    let next = outbox.id();
    tokio::pin!(next);
    assert!((&mut next).now_or_never().is_none());
    outbox.ack(0, 7..9);
    assert_eq!(next.await, FileId(7));
}

#[tokio::test]
async fn one_ack_names_the_sibling_streams_the_round_committed() {
    let outbox = Outbox::new(Window::new(100), 1..3);
    let sibling = outbox.sibling();
    sibling.join(TableId(7));
    outbox.siblings_acked(&[(TableId(7), 3), (TableId(8), 5)]);
    assert_eq!((sibling.acked(), outbox.acked()), (3, 0), "only the named stream's outbox");
}

/// Two ids; the coordinator refills (ids 3..9) only once a part names an id past half the block.
#[tokio::test]
async fn a_sibling_short_of_ids_publishes_every_table_so_the_refill_comes() {
    use crate::{engine::Sink, publish::Publisher};
    let (node, coordinator) = fg_link::pair(fg_link::Carrier::Mem(Default::default())).await.unwrap();
    let outbox = Outbox::new(Window::new(1 << 20), 1..3);
    let open = async |t: u64| node.open(&format!("publish/1/{t}")).await.unwrap();
    let mut p1 = Publisher::new(GenId(1), TableId(1), open(1).await, outbox.clone());
    let mut p2 = Publisher::new(GenId(1), TableId(2), open(2).await, outbox.sibling());
    let to = Some((crate::storage::ERRORS, fg_model::ids::JobId(7), TableId(9), (0, 0)));
    (p1.errors_to, p2.errors_to) = (to, to);
    let names = ["_id", "column", "error_type", "message", "traceback"];
    let text = |c: &str| -> ArrayRef { Arc::new(arrow_array::StringArray::from(vec![c])) };
    let errors = RecordBatch::try_from_iter(names.map(|n| (n, text(n)))).unwrap();
    let mut sink = Sink::new(crate::engine::tests::store(), p1, mpsc::channel(1).0, Duration::from_secs(60));
    sink.tables(vec![(p2, mpsc::channel(1).0)], Default::default());
    for _ in 0..2 {
        sink.error(errors.clone()); // the primary takes both ids; their parts are not sent yet
        sink.publisher.write_errors(&crate::engine::tests::store()).await.unwrap();
    }
    sink.publisher.siblings[0].fail(errors);
    let refilled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    for _ in 0..2 {
        let (s, refilled) = (coordinator.accept().await.unwrap(), refilled.clone());
        tokio::spawn(async move {
            while let Ok(Some(Msg::Part(p))) = s.recv().await {
                let used = p.errors.iter().any(|f| f.id.0 >= 2) && !refilled.swap(true, Relaxed);
                let ids = if used { 3..9 } else { 0..0 };
                drop(s.send(Msg::Ack { seq: p.seq, ids, blocks: 0..0, siblings: vec![] }).await);
            }
        });
    }
    let settled = tokio::time::timeout(Duration::from_secs(5), sink.settle_all()).await;
    assert!(settled.expect("the sibling got an id from the refill").is_ok());
}

/// A primary holding the whole upload window (e.g. a blob larger than the window) must publish when
/// a sibling needs window bytes for its own records, or the sibling blocks forever on `outbox.hold`.
#[tokio::test]
async fn a_sibling_short_of_window_publishes_every_table_so_room_comes() {
    use crate::{engine::Sink, publish::Publisher};
    let (node, coordinator) = fg_link::pair(fg_link::Carrier::Mem(Default::default())).await.unwrap();
    let outbox = Outbox::new(Window::new(1024), 1..99);
    let open = async |t: u64| node.open(&format!("publish/1/{t}")).await.unwrap();
    let p1 = Publisher::new(GenId(1), TableId(1), open(1).await, outbox.clone());
    let mut p2 = Publisher::new(GenId(1), TableId(2), open(2).await, outbox.sibling());
    p2.errors_to = Some((crate::storage::ERRORS, fg_model::ids::JobId(7), TableId(9), (0, 0)));
    let names = ["_id", "column", "error_type", "message", "traceback"];
    let text = |c: &str| -> ArrayRef { Arc::new(arrow_array::StringArray::from(vec![c])) };
    let errors = RecordBatch::try_from_iter(names.map(|n| (n, text(n)))).unwrap();
    let store = crate::engine::tests::store();
    let mut sink = Sink::new(store.clone(), p1, mpsc::channel(1).0, Duration::from_secs(60));
    sink.tables(vec![(p2, mpsc::channel(1).0)], Default::default());
    let big = vec![0x42u8; 2048];
    let hash = fg_store::store::blob_hash(&big);
    sink.publisher.checkpoint(&store, &hash, big).await.unwrap();
    sink.publisher.siblings[0].fail(errors);
    for _ in 0..2 {
        let s = coordinator.accept().await.unwrap();
        tokio::spawn(async move {
            while let Ok(Some(msg)) = s.recv().await {
                if let Msg::Part(p) = msg {
                    drop(s.send(Msg::Ack { seq: p.seq, ids: 0..0, blocks: 0..0, siblings: vec![] }).await);
                }
            }
        });
    }
    let settled = tokio::time::timeout(Duration::from_secs(5), sink.settle_all()).await;
    assert!(settled.expect("the sibling got window room after primary published").is_ok());
}

type Pushing = (mpsc::Sender<Msg>, mpsc::Sender<Vec<Follower>>, mpsc::Receiver<Msg>, Stream);

/// A push from gen 1 of table 2 with follower gen 7 on its edge.
async fn pushing() -> (Pushing, tokio::task::JoinHandle<()>) {
    let (mine, theirs) = fg_link::pair(fg_link::Carrier::Mem(Default::default())).await.unwrap();
    let mine = std::sync::Mutex::new(Some(mine));
    let dial: Dial =
        Arc::new(move |_| Box::pin(std::future::ready(Ok(mine.lock().unwrap().take().unwrap()))));
    let ((rows, pushed), (set, followers), (out, mut forwarded)) =
        (mpsc::channel(1), mpsc::channel(1), mpsc::channel(1));
    let push = tokio::spawn(push((GenId(1), TableId(2)), dial, pushed, followers, out));
    let early = Msg::Mark(fg_model::wire::Mark::Advanced(fg_model::ids::Pos(vec![1])));
    rows.send(early.clone()).await.unwrap(); // before the first follower set
    // A push that took it before its followers lost it; give it the chance (a bounded wait).
    let taken = async {
        while rows.capacity() == 0 {
            tokio::task::yield_now().await
        }
    };
    drop(tokio::time::timeout(Duration::from_millis(200), taken).await);
    set.send(vec![Follower { generation: GenId(7), node: "n".into(), addr: "a".into() }]).await.unwrap();
    let edge = theirs.accept().await.unwrap();
    assert_eq!(edge.recv().await.unwrap(), Some(Msg::Push(Push { table: TableId(2), writer: GenId(1) })));
    let first = tokio::time::timeout(Duration::from_secs(5), edge.recv()).await;
    assert_eq!(first.expect("rows sent before the follower set reach it").unwrap(), Some(early.clone()));
    assert_eq!(forwarded.recv().await, Some(early));
    ((rows, set, forwarded, edge), push)
}

#[tokio::test]
async fn rows_are_pushed_to_each_follower_on_its_edge() {
    let ((rows, set, mut forwarded, edge), _) = pushing().await;
    assert_eq!(edge.name(), "edge/1/2/7");
    let end = Msg::Mark(fg_model::wire::Mark::End);
    rows.send(end.clone()).await.unwrap();
    assert_eq!(edge.recv().await.unwrap(), Some(end.clone()));
    assert_eq!(forwarded.recv().await, Some(end), "and to `out`");
    set.send(vec![]).await.unwrap();
    assert_eq!(edge.recv().await.unwrap(), None, "a follower that left is closed");
}

#[tokio::test]
async fn a_slow_follower_holds_the_output_within_its_edge_credit() {
    let ((rows, _set, mut forwarded, edge), push) = pushing().await;
    let column = Arc::new(arrow_array::UInt64Array::from(vec![0u64; 1 << 20])) as _;
    let batch = arrow_array::RecordBatch::try_from_iter([("b", column)]).unwrap();
    let sends = 2 * fg_link::STREAM_CREDIT / (8 << 20);
    let feed = async move {
        for _ in 0..sends {
            rows.send(Msg::Rows { batch: batch.clone(), file: FileId(1) }).await.unwrap();
        }
    };
    let feed = tokio::spawn(feed);
    // The follower reads nothing yet: the output stops once its edge's credit is spent.
    let mut out = 0;
    while let Ok(Some(_)) = tokio::time::timeout(Duration::from_millis(500), forwarded.recv()).await {
        out += 1;
    }
    assert!(out * (8 << 20) <= fg_link::STREAM_CREDIT, "{out} batches went out past the edge's credit");
    // Once it reads, every row reaches it live and the output goes on.
    let drain = async { while forwarded.recv().await.is_some() {} };
    let read = async {
        let mut got = 0;
        while got < sends && matches!(edge.recv().await, Ok(Some(_))) {
            got += 1;
        }
        got
    };
    let done = tokio::time::timeout(Duration::from_secs(20), async { tokio::join!(read, drain, feed, push) });
    assert_eq!(done.await.expect("the output goes on").0, sends, "every row reached the follower");
}

#[tokio::test]
async fn a_follower_set_after_rows_went_out_gets_no_edge() {
    let ((rows, set, mut forwarded, edge), push) = pushing().await;
    let column = Arc::new(arrow_array::UInt64Array::from(vec![1u64])) as _;
    let batch = arrow_array::RecordBatch::try_from_iter([("b", column)]).unwrap();
    rows.send(Msg::Rows { batch, file: FileId(1) }).await.unwrap();
    assert!(matches!(edge.recv().await.unwrap(), Some(Msg::Rows { .. })));
    assert!(forwarded.recv().await.is_some());
    // Gen 8 follows from now on: it missed a row, so it gets no edge, and its lease is relet from
    // the store once this writer ends (`inbox::Writers::take`). Only gen 7's link could be dialed.
    let follower =
        |g: u64, addr: &str| Follower { generation: GenId(g), node: "n".into(), addr: addr.into() };
    set.send(vec![follower(7, "a"), follower(8, "b")]).await.unwrap();
    let end = Msg::Mark(fg_model::wire::Mark::End);
    rows.send(end.clone()).await.unwrap();
    assert_eq!(edge.recv().await.unwrap(), Some(end));
    drop((rows, set));
    while forwarded.recv().await.is_some() {}
    let done = tokio::time::timeout(Duration::from_secs(5), push).await;
    assert!(done.expect("the push ends").is_ok(), "no edge was opened to the late follower");
}

#[tokio::test]
async fn a_stored_checkpoint_is_read_from_its_span() {
    let s = fg_testkit::TempStore::default();
    let store = fg_store::objstore::Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let (bytes, hash) = (b"state".to_vec(), fg_store::store::blob_hash(b"state"));
    let mut pack = crate::storage::PackWriter::new(FileId(3));
    pack.push(crate::storage::blob_key(&hash).unwrap(), bytes.clone().into());
    pack.finish(&store).await.unwrap();
    let span = fg_model::formats::Span { pack: FileId(3), off: 0, len: 5 };
    let (call_key, k, key, prev_state, input_digest) =
        (Key([1; 16]), 0, Key([2; 16]), Key::default(), Key::default());
    let (state, read_version, reads, rows) = (Some(hash.clone()), 0, vec![], vec![]);
    let state_at = Some(fg_model::formats::blob_at(span));
    let link =
        LinkRecord { call_key, k, key, prev_state, state, state_at, input_digest, read_version, reads, rows };
    // The state of link 1, after a link 0 without one: a restart after a later hit reads it.
    let links = vec![LinkRecord { state: None, state_at: None, ..link.clone() }, LinkRecord { k: 1, ..link }];
    let start = fg_model::wire::ChainStart { call_key, block: 0, from: 0, links };
    assert_eq!(checkpoint(&store, &[start], &hash).await.unwrap(), bytes);
    assert!(checkpoint(&store, &[], &hash).await.is_err(), "a state the lease does not place");
}

#[tokio::test]
async fn an_owed_bundle_keeps_the_last_id_for_its_pack_so_its_files_get_a_refill() {
    let (node, coordinator) = fg_link::pair(fg_link::Carrier::Mem(Default::default())).await.unwrap();
    let outbox = Outbox::new(Window::new(1 << 20), 1..9);
    let mut p =
        crate::publish::Publisher::new(GenId(1), TableId(3), node.open("publish").await.unwrap(), outbox);
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    *p.bundle.lock().unwrap() = Some((store.clone(), "cd".repeat(32), b"code".to_vec()));
    let (tx, mut parts) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        let stream = coordinator.accept().await.unwrap();
        while let Ok(Some(msg)) = stream.recv().await {
            let Msg::Part(part) = msg else { continue };
            // As the coordinator: an ack refills only once committed files used up half the block.
            let ids = if part.files.is_empty() { 0..0 } else { 100 * part.seq..100 * part.seq + 8 };
            stream.send(Msg::Ack { seq: part.seq, ids, blocks: 0..0, siblings: vec![] }).await.unwrap();
            drop(tx.send(*part));
        }
    });
    for i in 0..10 {
        let (id, pos): (ArrayRef, ArrayRef) =
            (Arc::new(StringArray::from(vec![format!("r{i}")])), Arc::new(Pos::to_arrow(&[Pos(vec![i])])));
        let rows = RecordBatch::try_from_iter([("_id", id), ("_pos", pos)]).unwrap();
        let wrote = tokio::time::timeout(std::time::Duration::from_secs(5), p.rows(&store, &rows)).await;
        wrote.expect("the 9th fragment waits for a refill that its own held files would bring").unwrap();
    }
    let first = loop {
        let part =
            tokio::time::timeout(std::time::Duration::from_secs(5), parts.recv()).await.unwrap().unwrap();
        if !part.files.is_empty() {
            break part;
        }
    };
    let bundle = first.bundle.expect("the bundle pack goes with the first files");
    assert!(first.packs.iter().any(|k| k.id == bundle) && first.files.len() == 7, "{first:?}");
}
