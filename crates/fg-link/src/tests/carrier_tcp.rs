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
        assert_eq!(sock.tcp_keepalive_time().unwrap(), idle);
        assert_eq!(sock.tcp_keepalive_interval().unwrap(), interval);
        assert_eq!(sock.tcp_keepalive_retries().unwrap(), probes);
        assert_eq!(sock.tcp_user_timeout().unwrap(), Some(timeout));
    });
}
