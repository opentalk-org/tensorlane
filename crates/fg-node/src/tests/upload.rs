use super::*;
use fg_model::wire::Follower;
use fg_model::wire::Round;
use futures::FutureExt;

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
async fn rows_are_pushed_to_each_follower_on_its_edge() {
    let (mine, theirs) = fg_link::pair(fg_link::Carrier::Mem(Default::default())).await.unwrap();
    let mine = std::sync::Mutex::new(Some(mine));
    let dial: Dial = Arc::new(move |_| {
        let link = mine.lock().unwrap().take().expect("one dial per address");
        Box::pin(async move { Ok(link) })
    });
    let ((rows, pushed), (set, followers), (out, mut forwarded)) =
        (mpsc::channel(4), mpsc::channel(4), mpsc::channel(4));
    tokio::spawn(push((GenId(1), TableId(2)), dial, pushed, followers, out));
    let f = |g| Follower { generation: GenId(g), node: "n".into(), addr: "a".into() };
    set.send(vec![f(7)]).await.unwrap();
    let edge = theirs.accept().await.unwrap();
    assert_eq!(edge.name(), "edge/1/2/7");
    assert_eq!(edge.recv().await.unwrap(), Some(Msg::Push(Push { table: TableId(2), writer: GenId(1) })));
    rows.send(Msg::Mark(fg_model::wire::Mark::End)).await.unwrap();
    assert_eq!(edge.recv().await.unwrap(), Some(Msg::Mark(fg_model::wire::Mark::End)));
    assert_eq!(forwarded.recv().await, Some(Msg::Mark(fg_model::wire::Mark::End)), "and to `out`");
    set.send(vec![]).await.unwrap();
    assert_eq!(edge.recv().await.unwrap(), None, "a follower that left is closed");
}
