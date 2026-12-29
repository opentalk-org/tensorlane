//! The gateways beside an app, as the environment of its launcher asks for them.
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tl_api::GatewayConfig;
use tl_core::{Result, invalid};
use tl_engine::Engine;
use tl_run::Caller;
use tokio::time::MissedTickBehavior;
use tokio_rustls::TlsAcceptor;

use crate::backend::{EngineGatewayBackend, TelemetryProvider};
use crate::listener::{Background, GatewayServer};
use crate::pgwire::{PgWireConfig, serve_pgwire};
use crate::telemetry::{OtlpConfig, OtlpExporter, serve_metrics};
use crate::tokens::{TokenGrant, TokenRegistry};

const TELEMETRY_INTERVAL: Duration = Duration::from_secs(2);

/// The app that gateways are started for, and the project it reads.
pub struct AppGateway {
    pub engine: Arc<dyn Engine>,
    pub telemetry: Arc<dyn TelemetryProvider>,
    /// Name of the project. As a database, characters other than letters, digits, `-` and `_` become `_`.
    pub project: String,
    /// What the app may read.
    pub caller: Caller,
    pub token: String,
    pub branch: String,
}

/// The gateways that were started. They stop when this is dropped.
pub struct GatewayHandles {
    pub pgwire: Option<GatewayServer>,
    pub metrics: Option<GatewayServer>,
    pub otlp: Option<Arc<OtlpExporter>>,
    _pump: Option<Background>,
}

/// The gateways that the environment of this process asks for.
pub fn config_from_env() -> GatewayConfig {
    let set = |name| std::env::var(name).ok().filter(|value| !value.is_empty());
    GatewayConfig {
        sql: set("TL_SQL_WIRE_LISTEN"),
        metrics: set("TL_METRICS_LISTEN"),
        otlp: set("TL_OTLP_ENDPOINT"),
        token: set("TL_GATEWAY_TOKEN"),
    }
}

fn address(listen: &str) -> Result<SocketAddr> {
    listen
        .parse()
        .map_err(|_| invalid(format!("expected an IP address and a port to listen on, not {listen}")))
}

/// Start the configured gateways, or none. The token of the app reads what the app may read. The one of the
/// configuration reads everything, and once there is one, `/metrics` needs it. Without one, `/metrics` serves only
/// this machine.
pub async fn start(
    config: GatewayConfig,
    app: AppGateway,
    tls: Option<TlsAcceptor>,
) -> Result<Option<GatewayHandles>> {
    let GatewayConfig { sql, metrics, otlp, token: admin } = config;
    if sql.is_none() && metrics.is_none() && otlp.is_none() {
        return Ok(None);
    }
    let AppGateway { engine, telemetry, project, caller, token, branch } = app;
    let project: String = project
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || matches!(c, '-' | '_') { c } else { '_' })
        .collect();
    let sql = sql.map(|listen| address(&listen)).transpose()?;
    let metrics = metrics.map(|listen| address(&listen)).transpose()?;
    if let Some(listen) = metrics.filter(|listen| admin.is_none() && !listen.ip().is_loopback()) {
        return Err(invalid(format!(
            "metrics on {listen} need a token, set TL_GATEWAY_TOKEN or use 127.0.0.1"
        )));
    }
    if admin.as_ref() == Some(&token) {
        return Err(invalid("TL_GATEWAY_TOKEN reads everything and must differ from the token of the app"));
    }
    let tokens = TokenRegistry::default();
    tokens.register(&token, TokenGrant::of_app(&caller, project.clone(), branch))?;
    if let Some(admin) = &admin {
        tokens.register(admin, TokenGrant::full_access(caller.principal, project.clone()))?;
    }
    let backend =
        EngineGatewayBackend::new(project, caller.store, engine, Arc::new(tokens), telemetry.clone())
            .with_require_telemetry_token(admin.is_some());
    let backend = Arc::new(backend);

    let pgwire = match sql {
        Some(listen) => {
            Some(serve_pgwire(listen, tls.clone(), backend.clone(), PgWireConfig::default()).await?)
        }
        None => None,
    };
    let metrics = match metrics {
        Some(listen) => Some(serve_metrics(listen, tls, backend).await?),
        None => None,
    };
    let otlp = otlp.map(|endpoint| OtlpExporter::start(OtlpConfig::new(endpoint))).transpose()?.map(Arc::new);
    let pump = otlp.clone().map(|exporter| Background::spawn(pump(telemetry, exporter)));
    Ok(Some(GatewayHandles { pgwire, metrics, otlp, _pump: pump }))
}

/// Hand the counters of the project to the exporter for as long as it runs.
async fn pump(telemetry: Arc<dyn TelemetryProvider>, exporter: Arc<OtlpExporter>) {
    let mut ticker = tokio::time::interval(TELEMETRY_INTERVAL);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        ticker.tick().await;
        match telemetry.telemetry().await {
            Ok(report) => exporter.push_runtime(report),
            Err(error) => exporter.report_error(format!("no telemetry to export: {error}")),
        }
    }
}
