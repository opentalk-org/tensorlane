mod support;
use support::Peers;
use tl_net::{Carrier, Connect, Credit, Payload, PeerStream};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Duration, timeout};

const WINDOW: Credit = Credit { frames: 2, bytes: 1024 * 1024 };

#[tokio::test]
async fn authenticate_on_every_dial_and_reject_a_different_resume_scope() {
    let peers = Peers::new(WINDOW);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let scope = "run x, subscription y, generation 1, position 9".to_string();
    for i in 0..4 {
        let mut ticket = peers.ticket(addr.clone(), &scope, if i == 0 { 0 } else { u64::MAX });
        match i {
            1 => ticket.ca_pin.push('X'),
            2 => ticket.token.replace_range(0..2, "zz"),
            3 => ticket.peer.push('X'),
            _ => (),
        }
        let Err(error) = peers.client.open(ticket, &scope).await else { panic!() };
        assert_eq!(error.to_string(), "peer identity or ticket rejected");
    }
    for i in 0..5 {
        let ticket = peers.ticket(addr.clone(), &scope, u64::MAX);
        let expected = if i == 0 { "old generation" } else { &scope };
        let identity = if i == 1 { &peers.server_id } else { &peers.client_id };
        let windows: &[Credit] = if i == 2 { &[WINDOW; 2] } else { &[WINDOW] };
        let (client, server) = tokio::join!(peers.client.open(ticket, &scope), async {
            peers
                .server
                .accept(listener.accept().await.unwrap().0, identity, expected, windows, Carrier::Tls)
                .await
        });
        if i < 3 {
            assert!(client.is_err() && server.is_err());
            continue;
        }
        let client = client.unwrap();
        assert_eq!(client.carrier(), Carrier::Tls);
        let server = server.unwrap().remove(0);
        timeout(Duration::from_secs(3), async {
            for size in [0, 1, 1 << 20, 65536] {
                client.send(Payload::Bytes(vec![9; size].into())).await.unwrap();
                let frame = server.receive().await.unwrap().unwrap();
                let Payload::Bytes(data) = &*frame else { panic!() };
                assert_eq!(data.len(), size);
                assert!(data.iter().all(|b| *b == 9));
            }
            client.finish().unwrap();
            assert!(server.receive().await.unwrap().is_none());
            server.finish().unwrap();
            assert!(client.receive().await.unwrap().is_none());
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn producer_dials_out_and_relay_forwards_end_to_end_tls() {
    let peers = Peers::new(WINDOW);
    let relay = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = relay.local_addr().unwrap();
    let outbound = TcpStream::connect(addr).await.unwrap();
    let (mut first, _) = relay.accept().await.unwrap();
    let pump = tokio::spawn(async move {
        let (mut second, _) = relay.accept().await.unwrap();
        tokio::io::copy_bidirectional(&mut first, &mut second).await
    });
    let scope = "authorized relay".to_string();
    let mut ticket = peers.ticket("127.0.0.1:0".to_string(), &scope, u64::MAX);
    ticket.relay_fallback = Some(addr.to_string());
    let windows = &[WINDOW; 2];
    let (client, server) = tokio::join!(
        peers.client.connect(ticket, &scope, windows),
        peers.server.accept(outbound, &peers.client_id, &scope, windows, Carrier::Relay)
    );
    let (client, server) = (client.unwrap(), server.unwrap());
    assert_eq!(client[0].carrier(), Carrier::Relay);
    client[0].cancel();
    server[1].send(Payload::Bytes("relayed".into())).await.unwrap();
    timeout(Duration::from_secs(3), async {
        assert_eq!(client[1].receive().await.unwrap().unwrap().size(), 7);
        assert!(server[0].receive().await.is_err());
        pump.abort();
        assert!(server[1].receive().await.is_err());
        assert!(client[1].receive().await.is_err());
    })
    .await
    .unwrap();
}
