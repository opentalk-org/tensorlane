mod support;

use support::Peers;
use tl_net::{Carrier, Channel, Credit, Payload, PeerStream, PoolLayout};
use tokio::net::TcpListener;
use tokio::time::{Duration, timeout};

const WINDOW: Credit = Credit { frames: 1, bytes: 32 };
const BUDGET: Credit = Credit { frames: 5, bytes: 160 };

async fn exchange(client: &Channel<Payload>, server: &Channel<Payload>, message: &'static str) {
    client.send(Payload::Bytes(message.into())).await.unwrap();
    let received = server.receive().await.unwrap().unwrap();
    let Payload::Bytes(data) = &*received else { panic!() };
    assert_eq!(data.as_ref(), message.as_bytes());
}

#[test]
fn aggregate_windows_are_bounded_even_at_integer_limits() {
    assert!(PoolLayout::new(0, &[WINDOW], BUDGET).is_err());
    assert!(PoolLayout::new(2, &[WINDOW], BUDGET).is_err());
    assert!(PoolLayout::new(1, &[Credit::default()], BUDGET).is_err());
    for connections in [1, 2, 5] {
        assert!(PoolLayout::new(connections, &[WINDOW; 5], BUDGET).is_ok());
        for budget in [Credit { frames: 4, ..BUDGET }, Credit { bytes: 159, ..BUDGET }] {
            assert!(PoolLayout::new(connections, &[WINDOW; 5], budget).is_err());
        }
    }
    let max = Credit { frames: u32::MAX, bytes: u64::MAX };
    assert!(PoolLayout::new(2, &[max, WINDOW], max).is_err());
    assert!(PoolLayout::new(2, &[Credit { frames: 1, ..max }, WINDOW], max).is_err());
}

#[tokio::test]
async fn one_handshake_services_racing_opens_and_later_streams_after_finish() {
    let peers = Peers::new(WINDOW);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let scope = "one grant for five streams".to_string();
    let ticket = peers.ticket(listener.local_addr().unwrap().to_string(), &scope, u64::MAX);
    let layout = PoolLayout::new(1, &[WINDOW; 5], BUDGET).unwrap();
    let incoming = layout.clone().incoming(peers.server.clone(), peers.client_id.clone(), scope.clone());
    let pool = layout.outgoing(peers.client.clone(), ticket, scope);
    assert!(pool.open(5).await.is_err());
    timeout(Duration::from_secs(3), async {
        let (first, second, server) = tokio::join!(pool.open(0), pool.open(1), async {
            let socket = listener.accept().await.unwrap().0;
            drop(listener);
            incoming.accept(socket, Carrier::Tls).await.unwrap()
        });
        let (first, second) = (first.unwrap(), second.unwrap());
        exchange(&first, &server[0].1, "initial").await;
        exchange(&first, &server[0].1, "same stream").await;
        first.finish().unwrap();
        assert!(server[0].1.receive().await.unwrap().is_none());
        server[0].1.finish().unwrap();
        assert!(first.receive().await.unwrap().is_none());
        second.cancel();
        assert!(server[1].1.receive().await.is_err());
        assert!(pool.open(0).await.is_err());
        assert!(pool.open(1).await.is_err());
        let next = pool.open(2).await.unwrap();
        exchange(&next, &server[2].1, "new stream on same socket").await;
        let (left, right) = tokio::join!(pool.open(3), pool.open(3));
        assert_ne!(left.is_ok(), right.is_ok());
        server[4].1.cancel();
        // Ordered traffic on stream 2 ensures the earlier reset reached the client.
        exchange(&server[2].1, &next, "barrier").await;
        assert!(pool.open(4).await.is_err());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sockets_dial_independently_and_arrival_order_cannot_swap_streams() {
    let peers = Peers::new(WINDOW);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let scope = "five streams on two sockets".to_string();
    let ticket = peers.ticket(listener.local_addr().unwrap().to_string(), &scope, u64::MAX);
    let layout = PoolLayout::new(2, &[WINDOW; 5], BUDGET).unwrap();
    let incoming = layout.clone().incoming(peers.server.clone(), peers.client_id.clone(), scope.clone());
    let pool = layout.outgoing(peers.client.clone(), ticket, scope);
    timeout(Duration::from_secs(3), async {
        // Withhold the first handshake until a different socket has delivered data.
        let mut even = std::pin::pin!(pool.open(0));
        let first = tokio::select! {
            result = &mut even => panic!("unexpected admission: {}",result.is_ok()),
            accepted = listener.accept() => accepted.unwrap().0,
        };
        let (odd, odd_server) = tokio::join!(pool.open(3), async {
            incoming.accept(listener.accept().await.unwrap().0, Carrier::Tls).await.unwrap()
        });
        assert_eq!(odd_server.iter().map(|s| s.0).collect::<Vec<_>>(), [1, 3]);
        let odd = odd.unwrap();
        exchange(&odd, &odd_server[1].1, "odd").await;
        let (even, even_server) = tokio::join!(even, incoming.accept(first, Carrier::Tls));
        let even_server = even_server.unwrap();
        assert_eq!(even_server.iter().map(|s| s.0).collect::<Vec<_>>(), [0, 2, 4]);
        let even = even.unwrap();
        exchange(&even, &even_server[0].1, "even").await;
        drop(even_server);
        assert!(even.receive().await.is_err());
        assert!(pool.open(4).await.is_err());
        exchange(&odd, &odd_server[1].1, "still usable").await;
        exchange(&pool.open(1).await.unwrap(), &odd_server[0].1, "reused").await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reject_foreign_scopes_wrong_layout_and_replayed_socket_admission() {
    let peers = Peers::new(WINDOW);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let scope = "run 7 generation 4".to_string();
    let layout = PoolLayout::new(2, &[WINDOW; 4], BUDGET).unwrap();
    let incoming = layout.incoming(peers.server.clone(), peers.client_id.clone(), scope.clone());
    for trial in 0..4 {
        let scope = if trial == 0 { "run 7 generation 3".to_string() } else { scope.clone() };
        let ticket = peers.ticket(listener.local_addr().unwrap().to_string(), &scope, u64::MAX);
        let mut windows = [WINDOW; 4];
        if trial == 1 {
            // Change only a stream assigned to the *other* connection.
            windows[3].bytes -= 1;
        }
        let layout = PoolLayout::new(2, &windows, BUDGET).unwrap();
        let pool = layout.outgoing(peers.client.clone(), ticket, scope);
        let (client, server) = tokio::join!(pool.open(0), async {
            incoming.accept(listener.accept().await.unwrap().0, Carrier::Tls).await
        });
        assert_eq!(client.is_ok(), trial == 2);
        assert_eq!(server.is_ok(), trial == 2);
        if trial != 2 {
            // A failed session cannot silently dial again.
            assert!(timeout(Duration::from_secs(1), pool.open(2)).await.unwrap().is_err());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_simultaneous_opens_share_the_configured_number_of_sockets() {
    use std::sync::Arc;
    use tokio::task::JoinSet;

    const SOCKETS: usize = 16;
    const STREAMS: usize = 97;
    let peers = Peers::new(WINDOW);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let scope = "parallel transfers".to_string();
    let ticket = peers.ticket(listener.local_addr().unwrap().to_string(), &scope, u64::MAX);
    let budget = Credit { frames: STREAMS as u32, bytes: STREAMS as u64 * WINDOW.bytes };
    let layout = PoolLayout::new(SOCKETS, &[WINDOW; STREAMS], budget).unwrap();
    let incoming = Arc::new(layout.clone().incoming(peers.server, peers.client_id, scope.clone()));
    let pool = Arc::new(layout.outgoing(peers.client, ticket, scope));
    timeout(Duration::from_secs(10), async {
        let mut tasks = JoinSet::new();
        for index in 0..STREAMS {
            let pool = pool.clone();
            tasks.spawn(async move {
                let stream = pool.open(index).await.unwrap();
                stream.send(Payload::Bytes(vec![index as u8].into())).await.unwrap();
                stream.finish().unwrap();
                assert!(stream.receive().await.unwrap().is_none());
            });
        }
        for _ in 0..SOCKETS {
            let socket = listener.accept().await.unwrap().0;
            let incoming = incoming.clone();
            tasks.spawn(async move {
                let channels = incoming.accept(socket, Carrier::Tls).await.unwrap();
                for (index, stream) in channels {
                    let received = stream.receive().await.unwrap().unwrap();
                    let Payload::Bytes(data) = &*received else { panic!() };
                    assert_eq!(data.as_ref(), [index as u8]);
                    assert!(stream.receive().await.unwrap().is_none());
                    stream.finish().unwrap();
                }
            });
        }
        drop(listener);
        tasks.join_all().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelling_the_first_waiter_does_not_discard_a_shared_dial() {
    let peers = Peers::new(WINDOW);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let scope = "cancel first opener".to_string();
    let ticket = peers.ticket(listener.local_addr().unwrap().to_string(), &scope, u64::MAX);
    let layout = PoolLayout::new(1, &[WINDOW; 2], BUDGET).unwrap();
    let incoming = layout.clone().incoming(peers.server, peers.client_id, scope.clone());
    let pool = layout.outgoing(peers.client, ticket, scope);
    timeout(Duration::from_secs(3), async {
        // Drop the first waiter while the peer holds the only TCP socket.
        let socket = tokio::select! {
            result = pool.open(0) => panic!("unexpected admission: {}",result.is_ok()),
            accepted = listener.accept() => accepted.unwrap().0,
        };
        drop(listener);
        let (second, server) = tokio::join!(pool.open(1), incoming.accept(socket, Carrier::Tls));
        let server = server.unwrap();
        exchange(&second.unwrap(), &server[1].1, "second").await;
        exchange(&pool.open(0).await.unwrap(), &server[0].1, "first").await;
    })
    .await
    .unwrap();
}
