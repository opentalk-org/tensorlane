//! Open protocols over one project: read-only SQL (PostgreSQL wire v3) and telemetry (Prometheus, OTLP).
//! Queries reach the project through `tl_engine::Engine` only.
#![forbid(unsafe_code)]

mod backend;
mod env;
mod limits;
mod listener;
mod pgwire;
mod session;
#[cfg(test)]
mod session_tests;
mod sql;
mod telemetry;
mod tokens;

pub use backend::{EngineGatewayBackend, GatewayBackend, TelemetryProvider};
pub use env::{AppGateway, GatewayHandles, config_from_env, start};
pub use limits::QueryPermit;
pub use listener::GatewayServer;
pub use pgwire::{PgWireConfig, serve_pgwire};
pub use session::{GatewaySession, Quotas, parse_database_target};
pub use telemetry::{OtlpConfig, OtlpExporter, OtlpHealth, serve_metrics};
pub use tokens::{TokenAuthenticator, TokenGrant, TokenRegistry};
/// What a listener needs to serve TLS, in the version that this crate uses.
pub use tokio_rustls::TlsAcceptor;
