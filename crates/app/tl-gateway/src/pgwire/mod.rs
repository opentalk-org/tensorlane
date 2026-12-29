//! Read-only PostgreSQL wire protocol v3, with its simple queries only.
mod codec;
mod connection;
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
use crate::listener::{GatewayServer, listen};
use connection::Server;

#[derive(Clone, Debug)]
pub struct PgWireConfig {
    pub max_connections: usize,
    /// For each read and write until a client is authenticated.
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
    let limit = config.max_connections;
    let server = Arc::new(Server { tls, backend, config, limits: TokenLimits::default() });
    listen(addr, limit, move |stream| server.clone().serve(stream)).await
}
