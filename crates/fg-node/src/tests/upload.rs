use super::*;
use fg_model::wire::Round;
use futures::FutureExt;

#[tokio::test]
async fn upload_window_is_the_outbox() {
    let window = Window::new(100);
    let outbox = Outbox::new(window.clone(), 1..3);
    let first = outbox.try_hold(60).expect("room");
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
