use super::*;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, cast::AsArray, types::Int64Type};

#[tokio::test]
async fn memfd_arena_refs_release_and_backpressure() {
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(0..200));
    let bytes = Msg::Batch(RecordBatch::try_from_iter([("x", x)]).unwrap()).encode();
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
    let release = Some(released.try_recv().unwrap());
    let Some(Frame::Data { stream: 0, body: Body::Ref { offset, .. }, .. }) = release else {
        panic!("a release: {release:?}")
    };
    arena.free(offset);
    assert_eq!(third.await.unwrap(), a, "the freed range is reused");
}
