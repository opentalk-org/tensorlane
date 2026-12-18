use std::future::{Future, poll_fn};
use std::task::Poll;
use tl_net::{Credit, Payload, PeerStream, in_process, unix};
use tokio::net::UnixStream;
use tokio::time::{Duration, timeout};

const WINDOW: Credit = Credit { frames: 2, bytes: 4 };

async fn pending<F: Future>(mut future: std::pin::Pin<&mut F>) {
    poll_fn(|cx| {
        assert!(future.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
}

#[tokio::test]
async fn zero_copy_until_release_and_cancel_blocked_senders() {
    let (a, b) = in_process(WINDOW, |v: &Vec<u8>| Ok(v.len() as u64)).unwrap();
    let data = vec![42; 4];
    let ptr = data.as_ptr();
    assert!(a.send(vec![0; 5]).await.is_err());
    a.send(data).await.unwrap();
    let first = b.receive().await.unwrap().unwrap();
    assert_eq!(ptr, first.as_ptr());
    let mut next = std::pin::pin!(a.send(vec![1]));
    pending(next.as_mut()).await;
    a.send(vec![]).await.unwrap();
    pending(next.as_mut()).await;
    drop(first);
    next.await.unwrap();
    let mut blocked = std::pin::pin!(a.send(vec![]));
    pending(blocked.as_mut()).await;
    b.cancel();
    assert!(blocked.await.is_err());
    assert!(a.receive().await.is_err());
    assert!(b.receive().await.is_err());
}

#[tokio::test]
async fn cancelled_waits_do_not_steal_credit_or_frames() {
    let (a, b) = in_process(WINDOW, |_: &u32| Ok(4)).unwrap();
    {
        let mut wait = std::pin::pin!(b.receive());
        pending(wait.as_mut()).await;
        a.send(1).await.unwrap();
        let mut second = std::pin::pin!(a.send(2));
        pending(second.as_mut()).await;
    }
    assert_eq!(*b.receive().await.unwrap().unwrap(), 1);
    a.send(3).await.unwrap();
    a.finish().unwrap();
    assert!(a.send(4).await.is_err());
    drop(a);
    assert_eq!(*b.receive().await.unwrap().unwrap(), 3);
    assert!(b.receive().await.unwrap().is_none());
    assert!(b.send(5).await.is_err());
}

#[tokio::test]
async fn held_buffer_blocks_only_its_own_stream() {
    let (a, b) = UnixStream::pair().unwrap();
    let uid = a.peer_cred().unwrap().uid();
    let a = unix(a, uid, &[WINDOW; 3]).unwrap();
    let b = unix(b, uid, &[WINDOW; 3]).unwrap();
    timeout(Duration::from_secs(3), async {
        a[0].send(Payload::Bytes("1234".into())).await.unwrap();
        let held = b[0].receive().await.unwrap().unwrap();
        let mut more = std::pin::pin!(a[0].send(Payload::Bytes("abcd".into())));
        pending(more.as_mut()).await;
        a[1].cancel();
        assert!(b[1].receive().await.is_err());
        for i in 0u32..1025 {
            a[2].send(Payload::Bytes(i.to_be_bytes().to_vec().into())).await.unwrap();
            let received = b[2].receive().await.unwrap().unwrap();
            let Payload::Bytes(data) = &*received else { panic!() };
            assert_eq!(data.as_ref(), i.to_be_bytes());
        }
        pending(more.as_mut()).await;
        drop(held);
        more.await.unwrap();
        assert_eq!(b[0].receive().await.unwrap().unwrap().size(), 4);
        b[0].finish().unwrap();
        assert!(a[0].receive().await.unwrap().is_none());
        a[0].finish().unwrap();
        assert!(b[0].receive().await.unwrap().is_none());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn socket_rejects_bad_credentials_and_mismatched_windows() {
    let (a, b) = UnixStream::pair().unwrap();
    let uid = a.peer_cred().unwrap().uid();
    assert!(unix(a, uid ^ 1, &[WINDOW]).is_err());
    assert!(unix(b, uid, &[Credit::default()]).is_err());
    let (a, b) = UnixStream::pair().unwrap();
    let a = unix(a, uid, &[WINDOW]).unwrap();
    let b = unix(b, uid, &[WINDOW; 2]).unwrap();
    assert!(timeout(Duration::from_secs(2), a[0].receive()).await.unwrap().is_err());
    assert!(timeout(Duration::from_secs(2), b[0].receive()).await.unwrap().is_err());
}

#[tokio::test]
async fn invalid_headers_and_interrupted_payloads_never_produce_eof() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    for (id, kind, count, size) in
        [(0, 1, 0, u64::MAX), (0, 1, 0, 4), (1, 1, 0, 0), (0, 3, u32::MAX, 0), (0, 4, 0, 1), (0, 9, 0, 0)]
    {
        let (a, mut b) = UnixStream::pair().unwrap();
        let uid = a.peer_cred().unwrap().uid();
        let a = unix(a, uid, &[WINDOW]).unwrap();
        let mut preface = [0; 64];
        b.read_exact(&mut preface).await.unwrap();
        b.write_all(&preface).await.unwrap();
        b.write_u16(id).await.unwrap();
        b.write_u8(kind).await.unwrap();
        b.write_u8(0).await.unwrap();
        b.write_u32(count).await.unwrap();
        b.write_u64(size).await.unwrap();
        b.shutdown().await.unwrap();
        assert!(timeout(Duration::from_secs(2), a[0].receive()).await.unwrap().is_err());
    }
}

#[tokio::test]
async fn sizes_reorder_without_spending_another_frames_bytes() {
    let (a, b) = UnixStream::pair().unwrap();
    let uid = a.peer_cred().unwrap().uid();
    let window = Credit { frames: 64, bytes: 5 << 20 };
    let a = unix(a, uid, &[window]).unwrap().remove(0);
    let b = unix(b, uid, &[window]).unwrap().remove(0);
    timeout(Duration::from_secs(5), async {
        let sizes = [0, 5, 128, 255, 1, 1024, 32768, 3, 1 << 20, 7];
        tokio::join!(
            async {
                for i in 0..1025 {
                    a.send(Payload::Bytes(vec![i as u8; sizes[i % sizes.len()]].into())).await.unwrap();
                }
                a.finish().unwrap();
            },
            async {
                let mut retained = None;
                for i in 0..1025 {
                    let frame = b.receive().await.unwrap().unwrap();
                    let Payload::Bytes(data) = &*frame else { panic!() };
                    assert_eq!(data.len(), sizes[i % sizes.len()]);
                    assert!(data.iter().all(|v| *v == i as u8));
                    if i % 7 == 0 {
                        retained = Some(frame);
                    }
                }
                drop(retained);
                assert!(b.receive().await.unwrap().is_none());
                b.finish().unwrap();
            }
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn control_passes_a_bulk_transfer_before_the_bulk_frame_completes() {
    // Both frames are admitted before the writer gets scheduled. At 8 MiB
    // this cannot fit into the Unix send buffer in one write.
    let (a, b) = UnixStream::pair().unwrap();
    let uid = a.peer_cred().unwrap().uid();
    let windows = [Credit { frames: 1, bytes: 8 << 20 }, WINDOW];
    let a = unix(a, uid, &windows).unwrap();
    let b = unix(b, uid, &windows).unwrap();
    a[0].send(Payload::Bytes(vec![3; 8 << 20].into())).await.unwrap();
    a[1].send(Payload::Bytes("ping".into())).await.unwrap();
    timeout(Duration::from_secs(3), async {
        tokio::select! {
            biased;
            _ = b[0].receive()=>panic!("large frame starved the other stream"),
            result=b[1].receive()=>assert_eq!(result.unwrap().unwrap().size(),4),
        }
        let frame = b[0].receive().await.unwrap().unwrap();
        let Payload::Bytes(bytes) = &*frame else { panic!() };
        assert_eq!(bytes.len(), 8 << 20);
        assert!(bytes.iter().all(|v| *v == 3));
        drop(frame);
        a[0].send(Payload::Bytes("last".into())).await.unwrap();
        assert_eq!(b[0].receive().await.unwrap().unwrap().size(), 4);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancel_interrupts_socket_write_even_if_peer_stops_reading() {
    use tokio::io::AsyncReadExt;
    let (a, mut b) = UnixStream::pair().unwrap();
    let uid = a.peer_cred().unwrap().uid();
    let a = unix(a, uid, &[Credit { frames: 1, bytes: 16 << 20 }]).unwrap().remove(0);
    a.send(Payload::Bytes(vec![7; 16 << 20].into())).await.unwrap();
    b.read_exact(&mut [0; 81]).await.unwrap();
    let mut blocked = std::pin::pin!(a.send(Payload::Bytes("more".into())));
    pending(blocked.as_mut()).await;
    a.cancel();
    assert!(blocked.await.is_err());
    let mut rest = Vec::new();
    timeout(Duration::from_secs(2), b.read_to_end(&mut rest)).await.unwrap().unwrap();
    assert!(rest.len() < 16 << 20);
}

#[tokio::test]
async fn malformed_packet_or_continuation_does_not_deliver_a_valid_prefix() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    for kind in [6, 7] {
        let (a, mut b) = UnixStream::pair().unwrap();
        let uid = a.peer_cred().unwrap().uid();
        let a = unix(a, uid, &[WINDOW]).unwrap();
        let mut preface = [0; 64];
        b.read_exact(&mut preface).await.unwrap();
        let mut input = preface.to_vec();
        input.extend([0, 0, kind, 0, 0, 0, 0, if kind == 6 { 2 } else { 0 }]);
        input.extend(2u64.to_be_bytes());
        input.extend([0, 1, 7, 0, 2, 9]);
        b.write_all(&input).await.unwrap();
        b.shutdown().await.unwrap();
        assert!(timeout(Duration::from_secs(2), a[0].receive()).await.unwrap().is_err());
    }
}
