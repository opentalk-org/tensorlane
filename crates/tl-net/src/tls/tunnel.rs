//! SDK actors already implement framing and credit. Bind their byte stream
//! to a distinct protocol using the same mTLS and signed lease as data peers.
use super::*;
use crate::Socket;

fn protocol() -> String {
    tl_core::digest("actor-tunnel-v1", [b"session"])
}

impl Endpoint {
    pub fn tunnel(ca: Vec<u8>, cert: Vec<u8>, key: Vec<u8>, verifier: [u8; 32]) -> Result<Self> {
        Self::new(
            ca.into(),
            vec![cert.into()],
            key.try_into().map_err(|_| denied())?,
            verifier,
            "localhost".try_into().map_err(|_| denied())?,
            Credit { frames: 1, bytes: 65536 },
            Duration::from_secs(10),
        )
    }

    pub async fn accept_tunnel(&self, socket: Socket, peer: &str, scope: &str) -> Result<Socket> {
        let (_, stream) = self
            .incoming(socket, peer, scope, |proof| {
                if proof != protocol().as_bytes() {
                    return Err(denied());
                }
                Ok(())
            })
            .await?;
        Ok(Box::new(stream))
    }

    pub async fn open_tunnel(
        &self,
        socket: Socket,
        ticket: &PeerTicket<Hash>,
        scope: &str,
    ) -> Result<Socket> {
        self.validate(ticket, scope)?;
        Ok(Box::new(self.outgoing(socket, ticket, &protocol()).await?))
    }
}
