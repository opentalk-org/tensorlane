use super::*;
use fg_testkit::cases;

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
        assert_eq!(sock.tcp_notsent_lowat().unwrap(), CHUNK as u32, "a stripe holds one chunk unsent");
        assert_eq!(sock.tcp_keepalive_time().unwrap(), idle);
        assert_eq!(sock.tcp_keepalive_interval().unwrap(), interval);
        assert_eq!(sock.tcp_keepalive_retries().unwrap(), probes);
        assert_eq!(sock.tcp_user_timeout().unwrap(), Some(timeout));
    });
}

#[tokio::test]
async fn stripes_chunks_join_in_seq_order_until_a_stripe_fails() {
    let (tx, rx) = mpsc::channel(8);
    for (seq, bytes) in [(2, b"ef"), (0, b"ab"), (1, b"cd")] {
        tx.send(Ok((seq, bytes.to_vec()))).await.unwrap();
    }
    tx.send(Err(std::io::ErrorKind::ConnectionReset.into())).await.unwrap();
    let mut joined = Joined::new(rx);
    let mut got = [0; 6];
    joined.read_exact(&mut got).await.unwrap();
    assert_eq!(&got, b"abcdef", "chunks in seq order, whichever stripe brought them first");
    assert!(joined.read_u8().await.is_err(), "a stripe's failure ends the link");
}
