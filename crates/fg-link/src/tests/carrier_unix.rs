use super::*;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, cast::AsArray, types::Int64Type};

#[tokio::test]
async fn memfd_arena_refs_release_and_backpressure() {
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(0..200));
    let bytes = Msg::Batch(RecordBatch::try_from_iter([("x", x)]).unwrap()).encoded();
    let (bytes, (ctl, mut released)) = (bytes.unwrap(), tokio::sync::mpsc::unbounded_channel());
    let len = bytes.len() as u64;
    let cap = 2 * len.next_multiple_of(ALIGN) + ALIGN;
    let arena = Arena::new(cap).unwrap();
    let peer = Mapped::new(arena.map.fd.try_clone().unwrap()).unwrap();
    let (a, _b) = (arena.put(&bytes).await.unwrap(), arena.put(&bytes).await);
    let mut third = Box::pin(arena.put(&bytes));
    assert!(futures::poll!(&mut third).is_pending(), "the arena is full");
    let msg = Msg::decode(peer.lease(a, len, ctl).unwrap()).unwrap();
    let Msg::Batch(batch) = &msg else { panic!("a batch") };
    let values = batch.column(0).as_primitive::<Int64Type>().values();
    let (base, at) = (peer.0.ptr.as_ptr() as usize, values.as_ptr() as usize);
    assert!((base..base + cap as usize).contains(&at), "decoded in place");
    assert_eq!(values[199], 199);
    assert!(released.try_recv().is_err(), "held while the batch lives");
    drop(msg);
    let Ok(Frame::Release { offset }) = released.try_recv() else { panic!("a release") };
    arena.free(offset);
    assert_eq!(third.await.unwrap(), a, "the freed range is reused");
}

#[tokio::test]
async fn memfd_arena_reuses_its_lowest_free_pages() {
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(0..200));
    let bytes = Msg::Batch(RecordBatch::try_from_iter([("x", x)]).unwrap()).encoded().unwrap();
    let len = (bytes.len() as u64).next_multiple_of(ALIGN);
    let arena = Arena::new(64 * len).unwrap();
    let mut live = std::collections::VecDeque::new();
    for _ in 0..200 {
        let at = arena.put(&bytes).await.unwrap();
        assert!(at < 2 * len, "two live messages touch two messages' pages, not the arena: {at}");
        live.push_back(at);
        if live.len() == 2 {
            arena.free(live.pop_front().unwrap());
        }
    }
}

#[tokio::test]
async fn memfd_batch_send_copies_nothing() {
    let (a, b) = crate::pair(Carrier::Memfd).await.unwrap();
    let (tx, rx) = (a.open("big").await.unwrap(), b.accept().await.unwrap());
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(0..1 << 17));
    let before = crate::copied_bytes();
    tx.send(Msg::Batch(RecordBatch::try_from_iter([("x", x)]).unwrap())).await.unwrap();
    let Some(Msg::Batch(got)) = rx.recv().await.unwrap() else { panic!("a batch") };
    assert_eq!((got.num_rows(), crate::copied_bytes() - before), (1 << 17, 0), "rows, bytes copied");
}

#[test]
fn sockets_go_to_a_short_private_dir_whatever_the_temp_dir() {
    let short = std::env::temp_dir();
    let long = short.join("t".repeat(150));
    assert_eq!(socket_dir_in(&short).unwrap(), short, "a short temp dir holds the sockets");
    let dir = socket_dir_in(&long).unwrap();
    assert!(dir.as_os_str().len() <= SHORT, "{} fits SUN_LEN with room for names", dir.display());
    let meta = std::fs::metadata(&dir).unwrap();
    assert_eq!(std::os::unix::fs::PermissionsExt::mode(&meta.permissions()) & 0o077, 0, "private");
}
