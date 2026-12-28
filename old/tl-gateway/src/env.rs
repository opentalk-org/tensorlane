//! Gateway startup on a live `tl_server::Project`. The launcher's environment
//! (`TL_SQL_WIRE_LISTEN`, `TL_METRICS_LISTEN`, `TL_OTLP_ENDPOINT`) configures it.
use crate::{
    otlp::{OtlpConfig, OtlpExporter},
    pgwire::{PgWireConfig, PgWireServer, serve_pgwire},
    project_backend::{ProjectGatewayBackend, ProjectSqlFn, ProjectTelemetryFn, TokenGrant},
    prometheus::{MetricsServer, serve_metrics},
};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tl_api::{GatewayConfig, Inspection};
use tl_core::{Result, runtime};
use tl_run::Caller;
use tl_server::Project;
use tokio::task::JoinHandle;

pub struct GatewayHandles {
    pub pgwire: Option<PgWireServer>,
    pub metrics: Option<MetricsServer>,
    pub otlp: Option<Arc<OtlpExporter>>,
    otlp_pump: Option<JoinHandle<()>>,
}

impl Drop for GatewayHandles {
    fn drop(&mut self) {
        if let Some(pump) = self.otlp_pump.take() {
            pump.abort();
        }
    }
}

/// The gateways this process's environment asks for.
pub fn config_from_env() -> GatewayConfig {
    let set = |name| std::env::var(name).ok().filter(|s| !s.is_empty());
    GatewayConfig {
        sql: set("TL_SQL_WIRE_LISTEN"),
        metrics: set("TL_METRICS_LISTEN"),
        otlp: set("TL_OTLP_ENDPOINT"),
        token: set("TL_GATEWAY_TOKEN"),
    }
}

/// Start the configured gateways against `project`, registering `token` for
/// what its `caller` may read (and the gateway token, if any, for full access and
/// `/metrics`).
pub async fn start(
    config: GatewayConfig,
    project: Arc<Project>,
    caller: Caller,
    token: &str,
    branch: &str,
) -> Result<Option<GatewayHandles>> {
    let GatewayConfig { sql: sql_addr, metrics: metrics_addr, otlp: otlp_url, token: gw_token } = config;
    if sql_addr.is_none() && metrics_addr.is_none() && otlp_url.is_none() {
        return Ok(None);
    }
    let raw_name = project
        .repository()
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("project");
    let project_name: String = raw_name
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || matches!(c, '-' | '_') { c } else { '_' })
        .collect();
    let project_name = if project_name.is_empty() { "project".to_owned() } else { project_name };
    let sql_fn: ProjectSqlFn<_> = Arc::new(|proj, caller, branch, pinned_commit, query| {
        Box::pin(async move {
            if let Some(commit) = pinned_commit {
                let read = Inspection {
                    commit,
                    live: false,
                    block: None,
                    position: None,
                    trace: false,
                    trace_column: None,
                };
                proj.inspect(&caller, branch, query, Some(read)).await.map(|(_, result)| result)
            } else {
                proj.sql(&caller, branch, query).await
            }
        })
    });
    // Telemetry is the whole owner's, whatever the app may read.
    let owner = Caller::unlimited(caller.principal.clone(), caller.store.clone());
    let account = owner.clone();
    let tel_fn: ProjectTelemetryFn<_> = Arc::new(move |proj, caller| {
        let c = caller.unwrap_or_else(|| account.clone());
        Box::pin(async move { proj.telemetry(&c) })
    });
    let mut backend_builder = ProjectGatewayBackend::new(
        project_name.clone(),
        project.store().clone(),
        project.clone(),
        sql_fn,
        tel_fn,
    );
    if gw_token.is_some() {
        backend_builder = backend_builder.with_require_telemetry_token(true);
    }
    let backend = Arc::new(backend_builder);
    backend.register_token(
        token,
        TokenGrant::of_app(&caller, project_name.clone(), branch),
    )?;
    if let Some(admin_tok) = gw_token {
        backend.register_token(&admin_tok, TokenGrant::full_access(caller.principal.clone(), project_name))?;
    }

    let pgwire = if let Some(addr_str) = sql_addr {
        let addr: SocketAddr = addr_str.parse().map_err(runtime)?;
        Some(serve_pgwire(addr, None, backend.clone(), PgWireConfig::default()).await?)
    } else {
        None
    };
    let metrics = if let Some(addr_str) = metrics_addr {
        let addr: SocketAddr = addr_str.parse().map_err(runtime)?;
        Some(serve_metrics(addr, None, backend.clone()).await?)
    } else {
        None
    };
    let (otlp, otlp_pump) = if let Some(endpoint) = otlp_url {
        let exporter = Arc::new(OtlpExporter::start(OtlpConfig::new(endpoint))?);
        let exp_ref = exporter.clone();
        let proj_ref = project.clone();
        let pump_caller = owner.clone();
        let pump = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(2));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                if let Ok(report) = proj_ref.telemetry(&pump_caller) {
                    exp_ref.push_runtime(report);
                }
            }
        });
        (Some(exporter), Some(pump))
    } else {
        (None, None)
    };
    Ok(Some(GatewayHandles { pgwire, metrics, otlp, otlp_pump }))
}
