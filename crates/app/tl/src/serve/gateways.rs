//! SQL and metrics beside a server, for the tokens of its registry.
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use tl_api::{Permission, Query, TelemetryReport};
use tl_core::{Result, invalid};
use tl_gateway::{
    EngineGatewayBackend, GatewayBackend, GatewayServer, GatewaySession, OtlpConfig, OtlpExporter,
    PgWireConfig, QueryPermit, Quotas, TelemetryProvider, TokenAuthenticator, TokenGrant, TokenRegistry,
    config_from_env, serve_metrics, serve_pgwire,
};
use tl_run::StoreId;
use tl_server::{Server, Tls};
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;

use super::projects::Projects;
use crate::extension::HostOperations;

/// How often the counters go to a collector.
const EXPORT: Duration = Duration::from_secs(2);

/// The gateways that were started. They stop when this is dropped.
pub struct Gateways {
    pub pgwire: Option<GatewayServer>,
    pub metrics: Option<GatewayServer>,
    export: Option<JoinHandle<()>>,
}

impl Drop for Gateways {
    fn drop(&mut self) {
        if let Some(export) = &self.export {
            export.abort();
        }
    }
}

/// What the tokens of the server allow over the gateways. They are looked up for every query, so one that somebody
/// revokes or limits changes open connections too.
struct Tokens {
    server: Arc<Server>,
    store: StoreId,
    /// The project as databases are called.
    project: String,
    branch: String,
    /// The token of the environment, which reads everything over the gateways, and nothing elsewhere.
    own: TokenRegistry,
}

#[async_trait]
impl TokenAuthenticator for Tokens {
    async fn grant(&self, token: &str) -> Result<Option<TokenGrant>> {
        if let Some(own) = self.own.grant(token).await? {
            return Ok(Some(own));
        }
        let Some((principal, access)) = self.server.registry().access(&self.store, token).await? else {
            return Ok(None);
        };
        if !access.allow.contains_key(&Permission::Read) {
            return Ok(None);
        }
        let scope: Arc<tl_run::Scope> = access.scope().into();
        let (limits, usual) = (scope.limits, Quotas::default());
        let quotas = Quotas {
            max_query_rows: limits.rows.map_or(usual.max_query_rows, |most| most.min(usual.max_query_rows)),
            max_query_bytes: limits
                .bytes
                .map_or(usual.max_query_bytes, |most| most.min(usual.max_query_bytes)),
            max_qps: limits.requests_per_s.map_or(usual.max_qps, |most| {
                u32::try_from(most).map_or(usual.max_qps, |most| most.min(usual.max_qps))
            }),
            ..usual
        };
        Ok(Some(TokenGrant {
            principal,
            project: self.project.clone(),
            default_branch: self.branch.clone(),
            pinned_commit: None,
            allowed_tables: scope.tables.clone(),
            // The counters are about every table and branch.
            allow_telemetry: scope.reads_all(),
            scope,
            quotas,
        }))
    }
}

/// The counters of the project with those that only the server has.
struct Counters {
    host: HostOperations,
    server: Arc<Server>,
}

#[async_trait]
impl TelemetryProvider for Counters {
    async fn telemetry(&self) -> Result<TelemetryReport> {
        let mut report = self.host.telemetry().await?;
        self.server.measure(&self.host.name, &mut report);
        Ok(report)
    }
}

/// Counts the queries of a gateway among those of the server.
struct Counted {
    backend: EngineGatewayBackend,
    server: Arc<Server>,
    project: String,
}

#[async_trait]
impl GatewayBackend for Counted {
    async fn authorize(&self, token: &str, database: &str) -> Result<GatewaySession> {
        self.backend.authorize(token, database).await
    }

    async fn execute_sql(
        &self,
        session: &GatewaySession,
        query: &Query,
        permit: QueryPermit,
    ) -> Result<Vec<RecordBatch>> {
        let _open = self.server.query(&self.project);
        self.backend.execute_sql(session, query, permit).await
    }

    async fn telemetry(&self, token: Option<&str>) -> Result<TelemetryReport> {
        self.backend.telemetry(token).await
    }
}

/// A name that PostgreSQL clients can write as a database.
fn database(project: &str) -> String {
    let plain = |c: char| c.is_ascii_alphanumeric() || matches!(c, '-' | '_');
    project.chars().map(|c| if plain(c) { c } else { '_' }).collect()
}

fn address(listen: &str) -> Result<SocketAddr> {
    let wrong = |_| invalid(format!("expected an IP address and a port to listen on, not {listen}"));
    listen.parse().map_err(wrong)
}

/// Start what the environment asks for. It serves one project to the tokens of `server`. `operator` is the token
/// that may do everything there.
pub async fn gateways(
    projects: &Projects,
    server: &Arc<Server>,
    operator: &str,
    tls: Option<Tls>,
) -> Result<Option<Gateways>> {
    let config = config_from_env();
    if config.sql.is_none() && config.metrics.is_none() && config.otlp.is_none() {
        return Ok(None);
    }
    let named = std::env::var("TL_PROJECT").ok().filter(|name| !name.is_empty());
    if let Some(name) = &named {
        server.open(name).await?;
    }
    let projects = projects.opened();
    if let Some(name) = named.as_ref().filter(|name| !projects.contains_key(*name)) {
        return Err(invalid(format!("there is no project {name}, which TL_PROJECT names")));
    }
    let (name, (project, branch)) = match &named {
        Some(name) => projects.get_key_value(name),
        None => projects.iter().next().filter(|_| projects.len() == 1),
    }
    .ok_or_else(|| invalid("gateways serve one project, name it in TL_PROJECT"))?;
    let sql = config.sql.as_deref().map(address).transpose()?;
    let metrics = config.metrics.as_deref().map(address).transpose()?;
    let admin = config.token;
    if let Some(listen) = metrics.filter(|listen| admin.is_none() && !listen.ip().is_loopback()) {
        return Err(invalid(format!(
            "metrics on {listen} need a token, set TL_GATEWAY_TOKEN or use 127.0.0.1"
        )));
    }
    if admin.as_deref() == Some(operator) {
        return Err(invalid("TL_GATEWAY_TOKEN only reads and must differ from the token of the server"));
    }

    let host = HostOperations::new(project.clone(), name.clone(), true);
    let counters = Arc::new(Counters { host, server: server.clone() });
    let guarded = admin.is_some();
    let own = TokenRegistry::default();
    if let Some(admin) = &admin {
        let grant = TokenGrant::full_access("gateway", database(name));
        own.register(admin, TokenGrant { default_branch: branch.clone(), ..grant })?;
    }
    let tokens = Tokens {
        server: server.clone(),
        store: project.store.id.clone(),
        project: database(name),
        branch: branch.clone(),
        own,
    };
    let backend = EngineGatewayBackend::new(
        database(name),
        project.store.id.clone(),
        Arc::new(project.engine.clone()),
        Arc::new(tokens),
        counters.clone(),
    )
    .with_require_telemetry_token(guarded);
    let backend = Arc::new(Counted { backend, server: server.clone(), project: name.clone() });
    let tls = tls.map(|tls| tls.acceptor());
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
    let exporter = config.otlp.map(|endpoint| OtlpExporter::start(OtlpConfig::new(endpoint))).transpose()?;
    let export = exporter.map(|exporter| tokio::spawn(export(counters, exporter)));
    Ok(Some(Gateways { pgwire, metrics, export }))
}

/// Hand the counters of the project to the exporter for as long as it runs.
async fn export(counters: Arc<Counters>, exporter: OtlpExporter) {
    let mut ticker = tokio::time::interval(EXPORT);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut failing = false;
    loop {
        ticker.tick().await;
        match counters.telemetry().await {
            Ok(report) => {
                exporter.push_runtime(report);
                failing = false;
            }
            Err(error) if !failing => {
                eprintln!("no telemetry to export: {error}");
                failing = true;
            }
            Err(_same) => {}
        }
    }
}
