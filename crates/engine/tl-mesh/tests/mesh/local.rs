//! Delivery inside a process and between processes of one host.
#[cfg(target_os = "linux")]
use std::os::fd::OwnedFd;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
#[cfg(target_os = "linux")]
use tl_mesh::SealedMemfd;
use tl_mesh::{CUDA_HANDLE_BYTES, Credit, LocalTransport, PayloadRef, UnixTransport, in_process};

use crate::support::{bytes, frame, soon};

const WINDOW: Credit = Credit { frames: 4, bytes: 4 << 20 };

fn pair(window: Credit) -> (UnixTransport, UnixTransport) {
    let (a, b) = UnixTransport::pair().unwrap();
    (UnixTransport::new(a, window).unwrap(), UnixTransport::new(b, window).unwrap())
}

pub fn batch(rows: i64) -> RecordBatch {
    let schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
    RecordBatch::try_new(Arc::new(schema), vec![Arc::new(Int64Array::from_iter_values(0..rows))]).unwrap()
}

#[tokio::test]
async fn payloads_stay_in_place_inside_a_process() {
    let (sender, mut receiver) = in_process(WINDOW).unwrap();
    let batch = batch(1000);
    let values = batch.column(0).to_data().buffers()[0].as_ptr();
    let payload = PayloadRef::Batch(batch);
    soon(sender.send(frame("s", 0, 0, payload, true))).await.unwrap();
    drop(sender);
    let received = soon(receiver.recv()).await.unwrap().unwrap();
    let PayloadRef::Batch(received) = received.payload else { panic!("not a batch") };
    assert_eq!(received.column(0).to_data().buffers()[0].as_ptr(), values, "copied");
    assert!(soon(receiver.recv()).await.unwrap().is_none());
}

#[tokio::test]
async fn a_sender_waits_for_the_window_and_notices_a_receiver_that_leaves() {
    let (sender, mut receiver) = in_process(Credit { frames: 1, bytes: 100 }).unwrap();
    soon(sender.send(frame("s", 0, 0, bytes(0, 100), false))).await.unwrap();
    let blocked = tokio::spawn({
        let sender = sender.clone();
        async move { sender.send(frame("s", 0, 1, bytes(1, 100), false)).await }
    });
    tokio::task::yield_now().await;
    assert!(!blocked.is_finished());
    soon(receiver.recv()).await.unwrap().unwrap();
    // The first payload is in use until the next one is asked for.
    tokio::task::yield_now().await;
    assert!(!blocked.is_finished());
    assert_eq!(soon(receiver.recv()).await.unwrap().unwrap().seq, 1);
    soon(blocked).await.unwrap().unwrap();
    let blocked = tokio::spawn(async move { sender.send(frame("s", 0, 2, bytes(2, 100), false)).await });
    drop(receiver);
    assert!(soon(blocked).await.unwrap().is_err());
}

#[tokio::test]
async fn sealed_memory_and_cuda_handles_cross_the_socket() {
    let (a, b) = pair(WINDOW);
    let data = Bytes::from_iter((0..3_000_000_u32).map(|i| i as u8));
    soon(a.send_memfd("batches", data.clone())).await.unwrap();
    assert_eq!(soon(b.recv_memfd("batches")).await.unwrap(), data);

    let sent = PayloadRef::Batch(batch(10_000));
    soon(b.send("batches", sent.clone())).await.unwrap();
    assert_eq!(soon(a.recv("batches")).await.unwrap(), sent);

    let handle: [u8; CUDA_HANDLE_BYTES] = std::array::from_fn(|i| i as u8);
    soon(a.send_cuda_ipc("tensors", &handle)).await.unwrap();
    assert_eq!(soon(b.recv_cuda_ipc("tensors")).await.unwrap(), handle);
    assert!(a.send_cuda_ipc("tensors", &handle[1..]).await.is_err(), "too short");
}

#[cfg(target_os = "linux")]
#[test]
fn only_sealed_memory_is_mapped() {
    use rustix::fs::{MemfdFlags, SealFlags, fcntl_get_seals, memfd_create};
    let memfd = SealedMemfd::new(b"data").unwrap();
    assert_eq!(&memfd.map().unwrap()[..], b"data");
    let all = SealFlags::WRITE | SealFlags::GROW | SealFlags::SHRINK | SealFlags::SEAL;
    assert!(fcntl_get_seals(&memfd).unwrap().contains(all));
    assert!(rustix::io::write(&memfd, b"x").is_err());

    let open: OwnedFd = memfd_create("open", MemfdFlags::ALLOW_SEALING).unwrap();
    rustix::io::write(&open, b"data").unwrap();
    assert!(SealedMemfd::from_fd(open).is_err(), "its owner could still change it");
}

#[tokio::test]
async fn a_stalled_channel_does_not_hold_up_another() {
    let (a, b) = pair(Credit { frames: 2, bytes: 1 << 20 });
    let a = Arc::new(a);
    for seq in 0..2 {
        soon(a.send("slow", bytes(seq, 10))).await.unwrap();
    }
    let blocked = tokio::spawn({
        let a = a.clone();
        async move { a.send("slow", bytes(2, 10)).await }
    });
    for seq in 0..20 {
        soon(a.send("fast", bytes(seq, 10))).await.unwrap();
        assert_eq!(soon(b.recv("fast")).await.unwrap(), bytes(seq, 10));
    }
    assert!(!blocked.is_finished());
    for seq in 0..3 {
        assert_eq!(soon(b.recv("slow")).await.unwrap(), bytes(seq, 10));
    }
    soon(blocked).await.unwrap().unwrap();
}

#[tokio::test]
async fn data_outlives_its_sender_but_waiting_does_not() {
    let (a, b) = pair(WINDOW);
    soon(a.send("c", bytes(7, 10))).await.unwrap();
    drop(a);
    assert_eq!(soon(b.recv("c")).await.unwrap(), bytes(7, 10));
    assert!(soon(b.recv("c")).await.is_err());
}

#[tokio::test]
async fn senders_that_give_up_return_their_credit() {
    let one = Credit { frames: 1, bytes: 100 };
    let (sender, mut receiver) = in_process(one).unwrap();
    for _ in 0..3 {
        drop(sender.send(frame("s", 0, 0, bytes(0, 10), false)));
    }
    soon(sender.send(frame("s", 0, 0, bytes(0, 10), false))).await.unwrap();
    // This one waits for the window and is dropped there.
    let late =
        tokio::time::timeout(Duration::from_millis(20), sender.send(frame("s", 0, 1, bytes(1, 10), false)));
    assert!(late.await.is_err());
    soon(receiver.recv()).await.unwrap().unwrap();
    let (sent, received) =
        tokio::join!(soon(sender.send(frame("s", 0, 2, bytes(2, 10), true))), soon(receiver.recv()));
    sent.unwrap();
    assert_eq!(received.unwrap().unwrap().seq, 2);

    // A send that fails after it got its credit.
    let (a, b) = pair(one);
    let name = "n".repeat(20_000);
    for _ in 0..3 {
        assert!(soon(a.send(&name, bytes(0, 10))).await.is_err(), "the name does not fit into a packet");
    }
    let stored = |len: usize| {
        PayloadRef::Stored(tl_types::Extent { key: "k".repeat(len), ..tl_types::Extent::default() })
    };
    for _ in 0..3 {
        assert!(soon(a.send("c", stored(20_000))).await.is_err(), "the key does not fit into a packet");
    }
    soon(a.send("c", stored(10))).await.unwrap();
    assert_eq!(soon(b.recv("c")).await.unwrap(), stored(10));
}

/// A packet for channel `c` as the other process would send it.
#[cfg(target_os = "linux")]
fn packet(form: u8, frames: u64, bytes: u64) -> Vec<u8> {
    [&[form, 0, 1, 0][..], &frames.to_le_bytes(), &bytes.to_le_bytes(), b"c"].concat()
}

/// Send `packet` with `memfds`, and return whether the transport delivers a payload.
#[cfg(target_os = "linux")]
async fn accepts(packet: Vec<u8>, memfds: &[SealedMemfd]) -> bool {
    use rustix::net::{SendAncillaryBuffer, SendAncillaryMessage, SendFlags, sendmsg};
    let (near, far) = UnixTransport::pair().unwrap();
    let transport = UnixTransport::new(far, WINDOW).unwrap();
    let fds: Vec<_> = memfds.iter().map(std::os::fd::AsFd::as_fd).collect();
    let mut space = [std::mem::MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(2))];
    let mut control = SendAncillaryBuffer::new(&mut space);
    assert!(fds.is_empty() || control.push(SendAncillaryMessage::ScmRights(&fds)));
    sendmsg(&near, &[std::io::IoSlice::new(&packet)], &mut control, SendFlags::empty()).unwrap();
    soon(transport.recv("c")).await.is_ok()
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn shared_memory_is_charged_with_its_real_size() {
    let memfd = |len: usize| SealedMemfd::new(&vec![1; len]).unwrap();
    let raw = 2;
    assert!(accepts(packet(raw, 1, 1000), &[memfd(1000)]).await);
    assert!(!accepts(packet(raw, 1, 1), &[memfd(1000)]).await, "claims less than it sends");
    assert!(!accepts(packet(raw, 0, 1000), &[memfd(1000)]).await);
    assert!(!accepts(packet(raw, 1, 2000), &[memfd(1000), memfd(1000)]).await, "two descriptors");
    assert!(!accepts(packet(raw, 1, 0), &[]).await, "none");
    // More than the window takes all of it.
    assert!(accepts(packet(raw, 1, WINDOW.bytes), &[memfd(WINDOW.bytes as usize + 1)]).await);
}

#[tokio::test]
async fn a_channel_has_one_reader() {
    let (a, b) = pair(WINDOW);
    let b = Arc::new(b);
    let mut first = tokio::spawn({
        let b = b.clone();
        async move { b.recv("c").await }
    });
    assert!(tokio::time::timeout(Duration::from_millis(20), &mut first).await.is_err());
    assert!(soon(b.recv("c")).await.unwrap_err().to_string().contains("already being read"));
    soon(a.send("c", bytes(1, 10))).await.unwrap();
    assert_eq!(soon(first).await.unwrap().unwrap(), bytes(1, 10));
    // After the other process is gone, a new channel fails instead of waiting.
    drop(a);
    assert!(soon(b.recv("c")).await.is_err());
    assert!(soon(b.recv("new")).await.is_err() && soon(b.send("new", bytes(0, 1))).await.is_err());
}
