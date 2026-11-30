//! Link streams behave the same over every carrier, and a memfd `Ref` crosses processes without
//! a copy.

use arrow_array::{ArrayRef, Int64Array, RecordBatch, cast::AsArray, types::Int64Type};
use fg_link::{Carrier, Faults, Link, Listener, STREAM_CREDIT, Stream, copied_bytes, pair};
use fg_model::wire::Msg;
use fg_testkit::cases;
use std::{process::Command, sync::Arc};

const MIB: u64 = 1 << 20;
const PEER_ENV: &str = "FG_TEST_PEER";

/// One column `x` holding `values`.
fn batch(values: impl IntoIterator<Item = i64>) -> Msg {
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(values));
    Msg::Batch(RecordBatch::try_from_iter([("x", x)]).unwrap())
}

/// The values of a received batch.
async fn recv(s: &Stream) -> Vec<i64> {
    let Some(Msg::Batch(b)) = s.recv().await.unwrap() else { panic!("expected a batch") };
    b.column(0).as_primitive::<Int64Type>().values().to_vec()
}

#[tokio::test]
async fn streams_behave_alike_on_every_carrier() {
    cases!(for carrier in {
        "in-memory" => Carrier::Mem(Faults::default()),
        "unix+memfd" => Carrier::Memfd,
        "unix" => Carrier::Unix,
    } {
        let (a, b) = pair(carrier).await.unwrap();
        let tx = a.open("edge/t").await.unwrap();
        let rx = b.accept().await.unwrap();
        assert_eq!(rx.name(), "edge/t");
        for i in 0..100 {
            tx.send(batch([i])).await.unwrap();
        }
        for i in 0..100 {
            assert_eq!(recv(&rx).await, [i], "in order, once");
        }

        // 1 MiB sends until under 2 MiB of credit is left; then a 2 MiB send waits for the reader.
        let mut sent = 0;
        while tx.credit() >= 2 * MIB {
            tx.send(batch(0..(MIB / 8) as i64)).await.unwrap();
            sent += 1;
        }
        assert!(sent * MIB <= STREAM_CREDIT);
        let blocked = tx.send(batch(0..(MIB / 4) as i64));
        tokio::pin!(blocked);
        assert!(futures::poll!(&mut blocked).is_pending(), "no credit left");
        for _ in 0..sent {
            recv(&rx).await;
        }
        blocked.await.unwrap();
        assert_eq!(recv(&rx).await.len() as u64, MIB / 4);

        tx.close().await;
        assert!(rx.recv().await.unwrap().is_none(), "close reaches the reader after the data");
        let tx = b.open("edge/e").await.unwrap();
        let rx = a.accept().await.unwrap();
        tx.fail("boom").await;
        let error = rx.recv().await.unwrap_err();
        assert!(error.to_string().contains("boom"), "{error}");
    });
}

#[tokio::test]
async fn memfd_ref_crosses_processes_without_copy() {
    if let Ok(socket) = std::env::var(PEER_ENV) {
        // The child: sum the batch it maps, and report the bytes this process copied.
        let link = Link::dial(socket.as_ref()).await.unwrap();
        let s = link.accept().await.unwrap();
        let sum = recv(&s).await.iter().sum();
        s.send(batch([sum, copied_bytes() as i64])).await.unwrap();
        return s.close().await;
    }
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("link.sock");
    let listener = Listener::bind(&socket, Carrier::Memfd).await.unwrap();
    let test = "memfd_ref_crosses_processes_without_copy";
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env(PEER_ENV, &socket)
        .spawn()
        .unwrap();
    let link = listener.accept().await.unwrap();
    let s = link.open("edge/big").await.unwrap();
    let n = (8 * MIB / 8) as i64;
    s.send(batch(0..n)).await.unwrap();
    assert_eq!(recv(&s).await, [n * (n - 1) / 2, 0], "the child's sum, copied bytes");
    assert!(s.recv().await.unwrap().is_none());
    assert!(child.wait().unwrap().success());
}

#[tokio::test]
async fn device_refs_are_held_until_released_or_the_end() {
    let (a, b) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let tx = a.open("call/1").await.unwrap();
    let rx = b.accept().await.unwrap();
    [1, 2, 3].into_iter().for_each(|id| tx.hold_device(id));
    rx.send(Msg::Release(2)).await.unwrap();
    assert_eq!(tx.released().await, [2], "the reader released 2");
    rx.close().await;
    assert_eq!(tx.released().await, [1, 3], "closing releases the rest");
    assert!(tx.released().await.is_empty() && tx.recv().await.unwrap().is_none());
}
