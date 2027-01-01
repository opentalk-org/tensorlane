use std::time::Duration;

#[cfg(target_os = "linux")]
use rustix::net::{Shutdown, shutdown};

use super::*;

const WINDOW: Credit = Credit { frames: 1, bytes: 100 };

async fn soon<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(20), future).await.expect("took too long")
}

fn bytes() -> PayloadRef {
    PayloadRef::Bytes(Bytes::from_static(b"data"))
}

#[tokio::test]
async fn senders_without_credit_hear_that_nobody_reads_any_more() {
    let (near, far) = UnixTransport::pair().unwrap();
    let transport = Arc::new(UnixTransport::new(near, WINDOW).unwrap());
    soon(transport.send("full", bytes())).await.unwrap();
    let waiting = tokio::spawn({
        let transport = transport.clone();
        async move { transport.send("full", bytes()).await }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!waiting.is_finished());

    // On Linux SHUT_RD immediately fails peer writes while keeping the reverse direction open; on Darwin
    // AF_UNIX SHUT_RD does not deliver EPIPE until the peer descriptor closes.
    #[cfg(target_os = "linux")]
    shutdown(&far, Shutdown::Read).unwrap();
    #[cfg(not(target_os = "linux"))]
    drop(far);
    assert!(soon(transport.send("other", bytes())).await.is_err());
    assert!(soon(waiting).await.unwrap().is_err());
    assert!(soon(transport.send("new", bytes())).await.is_err());
    #[cfg(target_os = "linux")]
    {
        // What it sends still arrives.
        let receiving = tokio::time::timeout(Duration::from_millis(20), transport.recv("full"));
        assert!(receiving.await.is_err(), "failed instead of waiting");
    }
}

#[tokio::test]
async fn malformed_packets_are_refused_and_take_no_credit() {
    let (near, _far) = UnixTransport::pair().unwrap();
    let transport = UnixTransport::new(near, WINDOW).unwrap();
    let none = Credit::default();
    let one = |bytes| Credit { frames: 1, bytes };
    let (raw, cuda) = (Form::Bytes as u8, Form::Cuda as u8);
    let admit = |packet: &[u8], shared| transport.shared.admit(packet, shared);
    for (tag, credit, inline, shared, why) in [
        (CREDIT, none, &b"x"[..], None, "credit with inline bytes"),
        (CREDIT, none, b"", Some(1), "credit with shared bytes"),
        (raw, one(4), b"x", Some(4), "bytes in two places"),
        (raw, one(4), b"data", None, "inline instead of shared bytes"),
        (cuda, one(1), b"x", Some(1), "a handle in shared memory"),
        (raw, one(3), b"", Some(4), "less credit than it takes"),
        (raw, one(100), b"", Some(MAX_PAYLOAD + 1), "too large"),
        (9, one(1), b"x", None, "an unknown form"),
    ] {
        assert!(admit(&packet(tag, "c", credit, inline).unwrap(), shared).is_err(), "{why}");
    }
    let mut sound = packet(raw, "c", one(100), b"").unwrap();
    sound[1] = 1;
    assert!(admit(&sound, Some(MAX_PAYLOAD)).is_err(), "a reserved byte");
    assert!(admit(&sound[..HEADER - 1], None).is_err() && admit(&sound[..HEADER], None).is_err());

    sound[1] = 0;
    assert!(admit(&sound, Some(MAX_PAYLOAD)).unwrap().is_some(), "the window is still empty");
    assert!(admit(&sound, Some(MAX_PAYLOAD)).is_err(), "and now it is full");
    assert!(admit(&packet(CREDIT, "c", none, b"").unwrap(), None).unwrap().is_none());
}
