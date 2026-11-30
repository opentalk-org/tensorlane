use super::*;
use crate::Out;
use crate::stream::Event;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, cast::AsArray, types::Int64Type};
use fg_model::wire::{Frame, Msg};
use fg_testkit::cases;

fn batch(x: i64) -> Msg {
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values([x]));
    Msg::Batch(RecordBatch::try_from_iter([("x", x)]).unwrap())
}

#[tokio::test]
async fn stripes_reassemble_in_order() {
    // A peer stream's open, data and close, delivered in a random order as 64 stripes may.
    let (mut rng, n) = (7u64, 200);
    for _ in 0..20 {
        let (to_a, _keep) = tokio::sync::mpsc::channel(8);
        let (link, inlet) = Link::new(Out::Mem(to_a), 0, Faults::default());
        let (id, name) = (3, "edge/t".to_owned());
        let mut events = vec![Event::Frame(Frame::Open { stream: id, name })];
        events.extend((0..n).map(|seq| Event::Msg(id, seq, batch(seq as i64), 1)));
        events.push(Event::Frame(Frame::Close { stream: id, seq: n }));
        for i in (1..events.len()).rev() {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            events.swap(i, (rng >> 33) as usize % (i + 1));
        }
        let deliver = async {
            for e in events {
                inlet.deliver(e).await;
            }
        };
        let (_, stream) = tokio::join!(deliver, link.accept());
        let stream = stream.unwrap();
        for want in 0..n as i64 {
            let Some(Msg::Batch(b)) = stream.recv().await.unwrap() else { panic!("a batch") };
            assert_eq!(b.column(0).as_primitive::<Int64Type>().value(0), want);
        }
        assert!(stream.recv().await.unwrap().is_none(), "closed after every row");
    }
}

#[tokio::test]
async fn socket_options_follow_link_kind() {
    let s = std::time::Duration::from_secs;
    cases!(for (remote, idle, interval, probes, timeout) in {
        "loopback" => (false, s(2), s(2), 4, s(10)),
        "remote" => (true, s(10), s(5), 4, s(30)),
    } {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tcp = tokio::net::TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        options(&tcp, remote).unwrap();
        let sock = socket2::SockRef::from(&tcp);
        assert!(sock.keepalive().unwrap() && sock.tcp_nodelay().unwrap());
        assert_eq!(sock.tcp_keepalive_time().unwrap(), idle);
        assert_eq!(sock.tcp_keepalive_interval().unwrap(), interval);
        assert_eq!(sock.tcp_keepalive_retries().unwrap(), probes);
        assert_eq!(sock.tcp_user_timeout().unwrap(), Some(timeout));
    });
}
