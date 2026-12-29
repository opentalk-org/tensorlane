//! Forwards streams between peers that cannot reach each other. Their credit bounds what it buffers.
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use tl_core::Result;
use tl_types::PeerId;
use tokio::task::JoinHandle;

use super::connection::Connection;
use super::frame::send_control;
use super::listener::{PeerListener, Route, Streams, listen, refuse};
use super::stream::{Broken, Reader, SendStream, Wire, lost};
use super::tls::{PeerIdentity, Tls};

/// A relay endpoint. Dropping it closes its connections.
pub struct Relay {
    tls: Arc<Tls>,
    task: JoinHandle<()>,
}

impl Relay {
    pub fn start(listener: PeerListener, identity: PeerIdentity) -> Result<Self> {
        let tls = Arc::new(Tls::new(identity)?);
        let task = tokio::spawn(listen(tls.clone(), listener.tcp, None, Arc::new(Waiting::default())));
        Ok(Self { tls, task })
    }

    /// Use another certificate of the same peer from now on.
    pub fn renew(&self, identity: &PeerIdentity) -> Result<()> {
        self.tls.renew(identity)
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Peers that wait for streams.
#[derive(Default)]
struct Waiting(Mutex<HashMap<PeerId, Connection>>);

impl Waiting {
    async fn forward(&self, route: &Route) -> Wire<(SendStream, Reader)> {
        let connection = self.0.lock().unwrap_or_else(PoisonError::into_inner).get(&route.to).cloned();
        // It may be connecting right now, so this is no answer of the peer.
        let absent = || lost("the peer is not connected to the relay");
        let (mut out, input) = connection.ok_or_else(absent)?.open().await?;
        send_control(&mut out, route).await?;
        Ok((out, Reader::new(input)))
    }
}

impl Streams for Waiting {
    async fn stream(&self, route: Route, mut out: SendStream, mut input: Reader) {
        let (mut far_out, mut far_input) = match self.forward(&route).await {
            Ok(far) => far,
            Err(Broken::Failed(error)) => return refuse(&mut out, error).await,
            Err(_) => return out.abandon(),
        };
        let copied = tokio::try_join!(copy(&mut input, &mut far_out), copy(&mut far_input, &mut out));
        // A peer that lost its connection comes back, and one that stopped reading does not. The other side
        // has to know which it was. Dropping both ends means the latter.
        if let Err(Broken::Lost(_)) = copied {
            far_out.abandon();
            out.abandon();
        }
    }

    fn waiting(&self, peer: PeerId, connection: Connection) {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).insert(peer, connection);
    }
}

async fn copy(from: &mut Reader, to: &mut SendStream) -> Wire<()> {
    while let Some(data) = from.any().await? {
        to.send(data).await?;
    }
    to.finish()
}
