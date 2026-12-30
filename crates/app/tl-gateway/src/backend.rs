//! What the gateways need from a project, and its implementation over an engine.
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use async_trait::async_trait;
use tl_api::{Query, TelemetryReport};
use tl_core::{Error, Result, invalid, runtime};
use tl_engine::Engine;
use tl_run::{Caller, Scope, StoreId};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::timeout_at;

use crate::limits::QueryPermit;
use crate::session::{
    GatewaySession, Quotas, check_pin, collect_bounded_batches, parse_database_target, timed_out,
};
use crate::sql::{SqlAction, analyze};
use crate::tokens::{TokenAuthenticator, TokenGrant};

/// A project as the SQL and metrics gateways see it.
#[async_trait]
pub trait GatewayBackend: Send + Sync + 'static {
    /// What a token may read in a database now. The gateway asks when a client connects and again before each
    /// query, so this should answer from memory.
    async fn authorize(&self, token: &str, database: &str) -> Result<GatewaySession>;

    /// Run one read-only statement, which the gateway has checked against the session. There is at least one
    /// batch, which tells the columns, also when a query returns no rows. Keep the permit until the query really stops, even after a timeout.
    async fn execute_sql(
        &self,
        session: &GatewaySession,
        query: &Query,
        permit: QueryPermit,
    ) -> Result<Vec<RecordBatch>>;

    async fn telemetry(&self, token: Option<&str>) -> Result<TelemetryReport>;
}

/// Counters of the process that hosts the engine. The gateway has already authorized the reader.
#[async_trait]
pub trait TelemetryProvider: Send + Sync {
    async fn telemetry(&self) -> Result<TelemetryReport>;
}

/// One project, served by its engine.
pub struct EngineGatewayBackend {
    project: String,
    store: StoreId,
    engine: Arc<dyn Engine>,
    tokens: Arc<dyn TokenAuthenticator>,
    telemetry: Arc<dyn TelemetryProvider>,
    /// Queries of all tokens together.
    queries: Arc<Semaphore>,
    require_telemetry_token: bool,
}

impl EngineGatewayBackend {
    pub fn new(
        project: impl Into<String>,
        store: StoreId,
        engine: Arc<dyn Engine>,
        tokens: Arc<dyn TokenAuthenticator>,
        telemetry: Arc<dyn TelemetryProvider>,
    ) -> Self {
        Self {
            project: project.into(),
            store,
            engine,
            tokens,
            telemetry,
            queries: Arc::new(Semaphore::new(Quotas::default().max_concurrent_queries as usize * 4)),
            require_telemetry_token: false,
        }
    }

    pub fn with_max_concurrent_queries(mut self, max: usize) -> Self {
        self.queries = Arc::new(Semaphore::new(max.clamp(1, Semaphore::MAX_PERMITS)));
        self
    }

    pub fn with_require_telemetry_token(mut self, required: bool) -> Self {
        self.require_telemetry_token = required;
        self
    }

    /// The grant of a token, as long as it is one for this project.
    async fn grant(&self, token: &str) -> Result<TokenGrant> {
        let grant = if token.is_empty() { None } else { self.tokens.grant(token).await? };
        grant
            .filter(|grant| grant.project == self.project)
            .ok_or_else(|| Error::PermissionDenied("invalid gateway credentials".into()))
    }
}

/// What the engine reads for a session, and the scope that allows it.
fn version(session: &GatewaySession) -> Result<(String, Arc<Scope>)> {
    session.scope.branch(&session.branch)?;
    let Some(commit) = &session.pinned_commit else {
        return Ok((session.branch.clone(), session.scope.clone()));
    };
    check_pin(Some(commit))?;
    // The name of the branch means the commit too, and the engine allows no other version.
    let version = format!("{}@{commit}", session.branch);
    let scope = Scope { branches: Some([version.clone()].into()), ..(*session.scope).clone() };
    Ok((version, Arc::new(scope)))
}

#[async_trait]
impl GatewayBackend for EngineGatewayBackend {
    async fn authorize(&self, token: &str, database: &str) -> Result<GatewaySession> {
        let grant = self.grant(token).await?;
        check_pin(grant.pinned_commit.as_deref())?;
        let mut branch = grant.default_branch;
        if !database.trim().is_empty() {
            let (project, named) = parse_database_target(database)?;
            if project != self.project {
                return Err(Error::NotFound(format!("unknown project database '{project}'")));
            }
            if database.contains('@') && named != branch {
                if grant.pinned_commit.is_some() {
                    return Err(Error::PermissionDenied("pinned token cannot switch branches".into()));
                }
                branch = named;
            }
        }
        grant.scope.branch(&branch)?;
        Ok(GatewaySession {
            principal: grant.principal,
            project: grant.project,
            branch,
            pinned_commit: grant.pinned_commit,
            allowed_tables: grant.allowed_tables,
            scope: grant.scope,
            quotas: grant.quotas,
        })
    }

    async fn execute_sql(
        &self,
        session: &GatewaySession,
        query: &Query,
        permit: QueryPermit,
    ) -> Result<Vec<RecordBatch>> {
        let SqlAction::Query { statement } = analyze(&query.statement, &query.parameters, session)? else {
            return Err(invalid("this statement reads no table"));
        };
        let (version, scope) = version(session)?;
        let quotas = session.quotas.clone();
        let deadline = Instant::now() + Duration::from_millis(quotas.query_timeout_ms.max(1));
        let queued = timeout_at(deadline.into(), self.queries.clone().acquire_owned()).await;
        let place = queued.map_err(|_| runtime("query queue timed out"))?.map_err(runtime)?;
        let caller =
            Caller { principal: session.principal.clone(), store: self.store.clone(), scope, once: None };
        let query = Query { statement, parameters: query.parameters.clone() };
        let engine = self.engine.clone();
        // A join can compute for long without giving a timer its turn, so a task of its own runs the query. It
        // counts as running until it really stops, even if the client already has its answer or left.
        let mut running = JoinSet::new();
        running.spawn(async move {
            let _counted = (permit, place);
            let mut rows = engine.sql(&caller, &version, &query).await?;
            collect_bounded_batches(&mut rows, &quotas, deadline).await
        });
        let finished = timeout_at(deadline.into(), running.join_next()).await.map_err(|_| timed_out())?;
        finished.ok_or_else(|| runtime("the query did not start"))?.map_err(runtime)?
    }

    async fn telemetry(&self, token: Option<&str>) -> Result<TelemetryReport> {
        match token.filter(|token| !token.is_empty()) {
            Some(token) if !self.grant(token).await?.allow_telemetry => {
                Err(Error::PermissionDenied("token not permitted for telemetry".into()))
            }
            None if self.require_telemetry_token => {
                Err(Error::PermissionDenied("telemetry authentication required".into()))
            }
            _ => self.telemetry.telemetry().await,
        }
    }
}
