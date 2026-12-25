//! A second projection on a live authenticated socket still requires
//! authority for its own lease. The issuer, endpoint pins and CA cannot
//! change in place. A failed authorization always retires the connection.
use super::*;
use crate::PeerStream;

impl Endpoint {
    pub async fn request_next(
        &self,
        stream: &Channel<Payload>,
        ticket: &PeerTicket<Hash>,
        scope: &str,
    ) -> Result<()> {
        if stream.carrier() != Carrier::Tls {
            return Err(denied());
        }
        self.validate(ticket, scope)?;
        stream.send(Payload::Bytes(ticket.token.clone().into())).await
    }

    pub async fn admit_next(
        &self,
        stream: &Channel<Payload>,
        client: &str,
        scope: &str,
        expires_at_s: u64,
    ) -> Result<()> {
        if stream.carrier() != Carrier::Tls {
            return Err(denied());
        }
        let proof =
            timeout(self.deadline, stream.receive()).await.map_err(|_| denied())??.ok_or_else(denied)?;
        let Payload::Bytes(data) = &*proof else { return Err(denied()) };
        let signature = decode(std::str::from_utf8(data).map_err(|_| denied())?)?;
        self.verify(client, &self.identity, scope, expires_at_s, &signature)
    }
}
