//! Dedicated fallback for peers behind a firewall. Each endpoint receives
//! one private rendezvous credential over its authenticated node channel.
//! The relay transports the same opaque mTLS records as a direct socket.
use super::*;
use tl_core::Map;
use tl_job::RelayGrant;
use tokio::{io::AsyncReadExt, sync::oneshot};

type Token = [u8; 32];
type Routes = Arc<Mutex<Map<Token, oneshot::Sender<Socket>>>>;

#[derive(Clone)]
pub(super) struct Hub {
    address: SocketAddr,
    cert: Arc<Vec<u8>>,
    routes: Routes,
}

pub(super) struct Pair {
    routes: Routes,
    endpoints: [(Token, oneshot::Receiver<Socket>); 2],
}

impl Drop for Pair {
    fn drop(&mut self) {
        let mut routes = self.routes.lock().unwrap();
        for (key, _) in &self.endpoints {
            routes.remove(key);
        }
    }
}

impl Hub {
    pub fn reserve(&self) -> Result<(Pair, [RelayGrant; 2])> {
        let [a, b] = [crate::secret::random()?, crate::secret::random()?];
        let mut routes = self.routes.lock().unwrap();
        if a == b || routes.contains_key(&a) || routes.contains_key(&b) || routes.len() >= 128 {
            return Err(runtime("relay reservation unavailable"));
        }
        let endpoints = [a, b].map(|key| {
            let (send, receive) = oneshot::channel();
            routes.insert(key, send);
            (key, receive)
        });
        let grants = [a, b].map(|token| RelayGrant {
            address: self.address.to_string(),
            cert: (*self.cert).clone(),
            token,
        });
        Ok((Pair { routes: self.routes.clone(), endpoints }, grants))
    }
}

impl Pair {
    pub async fn forward(mut self) -> Result<()> {
        let [(_, a), (_, b)] = &mut self.endpoints;
        let (mut a, mut b) = timeout(Duration::from_secs(8), async { tokio::try_join!(a, b) })
            .await
            .map_err(runtime)?
            .map_err(runtime)?;
        tokio::io::copy_bidirectional(&mut a, &mut b).await.map_err(runtime)?;
        Ok(())
    }
}

pub(super) async fn listener(
    address: Option<SocketAddr>,
) -> Result<(Option<Hub>, impl Future<Output = Result<()>>)> {
    let mut hub = None;
    let mut service = None;
    if let Some(address) = address {
        if address.ip().is_unspecified() || address.ip().is_multicast() {
            return Err(invalid("relay_listen requires a unicast IP reachable by both nodes"));
        }
        let listener = TcpListener::bind(address).await.map_err(runtime)?;
        let identity = rcgen::generate_simple_self_signed(vec![address.ip().to_string()]).map_err(runtime)?;
        let cert = identity.cert.der().to_vec();
        let tls = tl_net::tls_identity(&cert, identity.signing_key.serialize_der())?;
        let routes = Routes::default();
        let address = listener.local_addr().map_err(runtime)?;
        service = Some((listener, tls, routes.clone()));
        hub = Some(Hub { address, cert: Arc::new(cert), routes });
    }
    Ok((hub, async move {
        let Some((listener, tls, routes)) = service else { return std::future::pending().await };
        let mut requests = JoinSet::new();
        loop {
            tokio::select! {
                Some(done) = requests.join_next() => { done.map_err(runtime)?; }
                incoming = listener.accept(), if requests.len() < 128 => {
                    let (tcp, _) = incoming.map_err(runtime)?;
                    let (tls, routes) = (tls.clone(), routes.clone());
                    requests.spawn(async move {
                        let _ = timeout(Duration::from_secs(4), async {
                            let mut token = [0; 32];
                            tcp.set_nodelay(true).ok()?;
                            let mut io = tls.accept(tcp).await.ok()?;
                            io.read_exact(&mut token).await.ok()?;
                            let send = routes.lock().unwrap().remove(&token)?;
                            send.send(Box::new(io)).ok()
                        }).await;
                    });
                }
            }
        }
    }))
}

#[tokio::test]
async fn pair_is_scoped_and_consumed_once() -> Result<()> {
    use tokio::io::AsyncWriteExt;
    let (hub, service) = listener(Some("127.0.0.1:0".parse().unwrap())).await?;
    let hub = hub.unwrap();
    let service = tokio::spawn(service);
    let (pair, [left, right]) = hub.reserve()?;
    let dial = |grant: RelayGrant| async move {
        let address = grant.address.parse::<std::net::SocketAddr>().map_err(runtime)?;
        let mut stream =
            tl_net::dial(address.ip().to_string(), address.port(), Some(&grant.cert), None).await?;
        stream.write_all(&grant.token).await.map_err(runtime)?;
        stream.flush().await.map_err(runtime)?;
        Ok::<_, Error>(stream)
    };
    let token = left.token;
    let mut a = dial(left).await?;
    let mut b = dial(right).await?;
    let transfer = tokio::spawn(pair.forward());
    a.write_all(b"hello").await.map_err(runtime)?;
    a.flush().await.map_err(runtime)?;
    let mut data = [0; 5];
    timeout(Duration::from_secs(4), b.read_exact(&mut data)).await.map_err(runtime)?.map_err(runtime)?;
    assert_eq!(&data, b"hello");
    assert!(!hub.routes.lock().unwrap().contains_key(&token));
    drop(hub.reserve()?);
    assert!(hub.routes.lock().unwrap().is_empty());
    transfer.abort();
    service.abort();
    Ok(())
}
