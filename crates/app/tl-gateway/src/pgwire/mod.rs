//! Read-only PostgreSQL wire protocol v3, with simple and prepared queries.
mod binary;
mod cancel;
mod codec;
mod connection;
mod extended;
mod messages;
mod params;
mod prepared;
mod query;
mod refusal;
mod rows;
#[cfg(test)]
mod tests;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tl_core::Result;
use tokio_rustls::TlsAcceptor;

use crate::backend::GatewayBackend;
use crate::limits::TokenLimits;
use crate::listener::{GatewayServer, listen, places};
use connection::Server;

/// Connections at once that have not said yet what they want, unless there may be more clients than that. Requests
/// to cancel are among them, so they get through when clients take all places.
const MIN_HANDSHAKES: usize = 64;

#[derive(Clone, Debug)]
pub struct PgWireConfig {
    /// Clients at once that signed in or are about to.
    pub max_connections: usize,
    /// For each read and write until a client is authenticated. It has at most 5 seconds to say what it wants.
    pub handshake_timeout: Duration,
    /// For the next message of a client, and for it to take a reply.
    pub idle_timeout: Duration,
}

impl Default for PgWireConfig {
    fn default() -> Self {
        Self {
            max_connections: 128,
            handshake_timeout: Duration::from_secs(10),
            idle_timeout: Duration::from_secs(300),
        }
    }
}

/// Serve SQL. Clients send their token as the password, so without `tls` anyone on the way can read it.
pub async fn serve_pgwire<B: GatewayBackend>(
    addr: SocketAddr,
    tls: Option<TlsAcceptor>,
    backend: Arc<B>,
    config: PgWireConfig,
) -> Result<GatewayServer> {
    let handshakes = config.max_connections.max(MIN_HANDSHAKES);
    let server = Arc::new(Server {
        tls,
        backend,
        clients: places(config.max_connections),
        config,
        limits: TokenLimits::default(),
        cancels: Arc::default(),
    });
    listen(addr, handshakes, move |stream, handshake| server.clone().serve(stream, handshake)).await
}
