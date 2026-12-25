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
    for i in 0..6 {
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
            let next = peers.ticket(addr.clone(), "next projection", u64::MAX);
            assert!(peers.client.request_next(&client, &next, &scope).await.is_err());
            let expired = peers.ticket(addr.clone(), "next projection", 0);
            assert!(peers.client.request_next(&client, &expired, "next projection").await.is_err());
            peers.client.request_next(&client, &next, "next projection").await.unwrap();
            if i == 3 {
                assert!(peers.server.admit_next(&server, identity, &scope, u64::MAX).await.is_err());
                return;
            }
            peers.server.admit_next(&server, identity, "next projection", u64::MAX).await.unwrap();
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

#[cfg(target_os = "linux")]
#[tokio::test]
async fn sealed_descriptor_requires_the_signed_scope_and_window() {
    use rustix::fs::{MemfdFlags, SealFlags, fcntl_add_seals, memfd_create};
    use std::{fs::File, io::Write, os::unix::fs::FileExt};

    let peers = Peers::new(WINDOW);
    let mut file =
        File::from(memfd_create("column", MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING).unwrap());
    file.write_all(&[17; 4096]).unwrap();
    fcntl_add_seals(&file, SealFlags::WRITE | SealFlags::GROW | SealFlags::SHRINK | SealFlags::SEAL).unwrap();
    let data = tl_net::Sealed::new(file).unwrap();
    for scope in ["stale", "column"] {
        let ticket = peers.ticket("local".into(), "column", u64::MAX);
        let (a, b) = tokio::net::UnixStream::pair().unwrap();
        let (sent, received) = tokio::join!(
            peers.server.send_shared(a, &peers.client_id, scope, &data),
            peers.client.receive_shared(b, &ticket, "column")
        );
        if scope == "stale" {
            assert!(sent.is_err() && received.is_err());
            continue;
        }
        sent.unwrap();
        let mut bytes = [0; 4096];
        received.unwrap().file().read_exact_at(&mut bytes, 0).unwrap();
        assert_eq!(bytes, [17; 4096]);
    }
}
