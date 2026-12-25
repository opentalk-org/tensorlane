//! Concrete `ProjectGatewayBackend<S>` wrapping `tl_coord::Project<S>` with
//! token scoping, concurrency limits, and budgets.

use crate::{
    BoxFuture, GatewayBackend, GatewaySession, Quotas, collect_bounded_batches, parse_database_target,
    sql_guard,
};
use arrow_array::RecordBatch;
use std::{
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};
use tl_api::{Query, TelemetryReport};
use tl_coord::{Project, QueryResult};
use tl_core::{Error, Hash, Map, Result, Set, digest, invalid, runtime};
use tl_run::{Caller, CommitId, Scope, StoreId};
use tokio::sync::Semaphore;

/// Scope and quotas attached to a gateway bearer/password token.
#[derive(Clone, Debug)]
pub struct TokenGrant {
    pub principal: String,
    pub project: String,
    pub default_branch: String,
    pub pinned_commit: Option<CommitId>,
    pub allowed_tables: Option<Set<String>>,
    pub scope: Arc<Scope>,
    pub quotas: Quotas,
    pub allow_telemetry: bool,
}

impl TokenGrant {
    pub fn full_access(principal: impl Into<String>, project: impl Into<String>) -> Self {
        Self {
            principal: principal.into(),
            project: project.into(),
            default_branch: "main".into(),
            pinned_commit: None,
            allowed_tables: None,
            scope: Scope::everything(),
            quotas: Quotas::default(),
            allow_telemetry: true,
        }
    }

    /// The tables an app's token may read.
    pub fn of_app(caller: &Caller, project: impl Into<String>, default_branch: impl Into<String>) -> Self {
        Self {
            principal: caller.principal.clone(),
            project: project.into(),
            default_branch: default_branch.into(),
            pinned_commit: None,
            allowed_tables: caller.scope.tables.clone(),
            scope: caller.scope.clone(),
            quotas: Quotas::default(),
            allow_telemetry: false,
        }
    }
}

/// Typed SQL execution hook bound to a `Project<S>`.
/// Keeps `tl-gateway` independent of `tl-store` while invoking `Project::sql` /
/// `Project::inspect` (for pinned commits) directly.
pub type ProjectSqlFn<S> = Arc<
    dyn Fn(
            Arc<Project<S>>,
            Caller,
            String,
            Option<CommitId>,
            Query,
        ) -> BoxFuture<'static, Result<QueryResult>>
        + Send
        + Sync,
>;

/// Typed telemetry snapshot hook bound to a `Project<S>`.
pub type ProjectTelemetryFn<S> =
    Arc<dyn Fn(Arc<Project<S>>, Option<Caller>) -> BoxFuture<'static, Result<TelemetryReport>> + Send + Sync>;

struct TokenEntry {
    grant: TokenGrant,
}

/// Production `GatewayBackend` wrapping a `tl_coord::Project<S>` with token scopes,
/// concurrency semaphores, and query budgets.
pub struct ProjectGatewayBackend<S: Send + Sync + 'static> {
    project_name: String,
    store: StoreId,
    project: Arc<Project<S>>,
    sql_fn: ProjectSqlFn<S>,
    telemetry_fn: ProjectTelemetryFn<S>,
    tokens: RwLock<Map<Hash, TokenEntry>>,
    global_permits: Arc<Semaphore>,
    require_telemetry_token: bool,
}

impl<S: Send + Sync + 'static> ProjectGatewayBackend<S> {
    pub fn new(
        project_name: impl Into<String>,
        store: StoreId,
        project: Arc<Project<S>>,
        sql_fn: ProjectSqlFn<S>,
        telemetry_fn: ProjectTelemetryFn<S>,
    ) -> Self {
        let max_concurrent = Quotas::default().max_concurrent_queries.max(1) as usize;
        Self {
            project_name: project_name.into(),
            store,
            project,
            sql_fn,
            telemetry_fn,
            tokens: RwLock::new(Map::new()),
            global_permits: Arc::new(Semaphore::new(max_concurrent * 4)),
            require_telemetry_token: false,
        }
    }

    pub fn with_max_concurrent_queries(mut self, max: usize) -> Self {
        self.global_permits = Arc::new(Semaphore::new(max.max(1)));
        self
    }

    pub fn with_require_telemetry_token(mut self, required: bool) -> Self {
        self.require_telemetry_token = required;
        self
    }

    /// Register a token using its BLAKE3 key digest; raw token bytes are never stored.
    pub fn register_token(&self, token: &str, grant: TokenGrant) -> Result<()> {
        if token.is_empty() {
            return Err(invalid("gateway token must not be empty"));
        }
        let key = token_key(token);
        let mut guard = self.tokens.write().map_err(runtime)?;
        guard.insert(key, TokenEntry { grant });
        Ok(())
    }

    pub fn revoke_token(&self, token: &str) -> Result<bool> {
        let key = token_key(token);
        let mut guard = self.tokens.write().map_err(runtime)?;
        Ok(guard.remove(&key).is_some())
    }

    fn lookup_token(&self, token: &str) -> Result<Option<TokenGrant>> {
        let key = token_key(token);
        let guard = self.tokens.read().map_err(runtime)?;
        Ok(guard.get(&key).map(|entry| entry.grant.clone()))
    }
}

fn token_key(token: &str) -> Hash {
    digest("tl-gateway/token/1", [token.as_bytes()])
}

impl<S: Send + Sync + 'static> GatewayBackend for ProjectGatewayBackend<S> {
    fn authorize(&self, token: &str, database: &str) -> Result<GatewaySession> {
        if token.is_empty() {
            return Err(Error::PermissionDenied("missing authentication token".into()));
        }
        let (req_project, req_branch) = if database.trim().is_empty() {
            (self.project_name.clone(), "main".to_owned())
        } else {
            parse_database_target(database)?
        };
        if req_project != self.project_name {
            return Err(Error::NotFound(format!("unknown project database '{req_project}'")));
        }

        if let Some(grant) = self.lookup_token(token)? {
            if grant.project != req_project {
                return Err(Error::PermissionDenied("token not authorized for project".into()));
            }
            if grant.pinned_commit.is_some() && database.contains('@') && req_branch != grant.default_branch {
                return Err(Error::PermissionDenied("pinned token cannot switch branches".into()));
            }
            let branch = if database.contains('@') { req_branch } else { grant.default_branch };
            return Ok(GatewaySession {
                principal: grant.principal,
                project: grant.project,
                branch,
                pinned_commit: grant.pinned_commit,
                allowed_tables: grant.allowed_tables,
                scope: grant.scope,
                quotas: grant.quotas,
            });
        }

        Err(Error::PermissionDenied("invalid gateway credentials".into()))
    }

    fn is_valid(&self, token: &str) -> bool {
        if token.is_empty() {
            return false;
        }
        matches!(self.lookup_token(token), Ok(Some(_)))
    }

    fn execute_sql<'a>(
        &'a self,
        session: &'a GatewaySession,
        sql: &'a str,
    ) -> BoxFuture<'a, Result<Vec<RecordBatch>>> {
        Box::pin(async move {
            sql_guard::analyze(sql, session).map_err(Error::from)?;
            let timeout_ms = session.quotas.query_timeout_ms.max(1);
            let deadline = Instant::now() + Duration::from_millis(timeout_ms);
            let _global = tokio::time::timeout(
                deadline.saturating_duration_since(Instant::now()),
                self.global_permits.clone().acquire_owned(),
            )
            .await
            .map_err(|_| Error::Runtime("query concurrency queue timed out".into()))?
            .map_err(runtime)?;

            let caller = Caller {
                principal: session.principal.clone(),
                store: self.store.clone(),
                scope: session.scope.clone(),
                once: None,
            };
            let request = Query { statement: sql.to_owned(), parameters: Default::default() };
            let mut result = tokio::time::timeout(
                deadline.saturating_duration_since(Instant::now()),
                (self.sql_fn)(
                    self.project.clone(),
                    caller,
                    session.branch.clone(),
                    session.pinned_commit.clone(),
                    request,
                ),
            )
            .await
            .map_err(|_| Error::Runtime("query timed out".into()))??;

            let schema = result.batches().schema().clone();
            let mut batches = collect_bounded_batches(result.batches(), &session.quotas, deadline).await?;
            if batches.is_empty() {
                batches.push(RecordBatch::new_empty(schema));
            }
            Ok(batches)
        })
    }

    fn telemetry<'a>(&'a self, token: Option<&'a str>) -> BoxFuture<'a, Result<TelemetryReport>> {
        Box::pin(async move {
            let caller = match token {
                Some(tok) if !tok.is_empty() => {
                    if let Some(grant) = self.lookup_token(tok)? {
                        if !grant.allow_telemetry {
                            return Err(Error::PermissionDenied("token not permitted for telemetry".into()));
                        }
                        Some(Caller::unlimited(grant.principal, self.store.clone()))
                    } else {
                        return Err(Error::PermissionDenied("invalid telemetry token".into()));
                    }
                }
                _ if self.require_telemetry_token => {
                    return Err(Error::PermissionDenied("telemetry authentication required".into()));
                }
                _ => None,
            };
            (self.telemetry_fn)(self.project.clone(), caller).await
        })
    }
}
