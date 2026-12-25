//! Open protocol gateways: read-only SQL wire (PostgreSQL wire v3) and
//! standard telemetry export (Prometheus `/metrics` + async OTLP push).
#![forbid(unsafe_code)]

mod env;
mod otlp;
mod otlp_encode;
mod pgwire;
mod pgwire_codec;
mod pgwire_limits;
mod project_backend;
mod prometheus;
mod sql_guard;
mod sql_lexer;
mod sql_scope;

pub use env::{GatewayHandles, config_from_env, start};
pub use otlp::{OtlpBatch, OtlpConfig, OtlpExporter, OtlpHealth, build_otlp_payload};
pub use pgwire::{PgWireConfig, PgWireServer, serve_pgwire};
pub use project_backend::{ProjectGatewayBackend, ProjectSqlFn, ProjectTelemetryFn, TokenGrant};
pub use prometheus::{MetricsServer, PROMETHEUS_CONTENT_TYPE, render_prometheus, serve_metrics};
pub use sql_guard::{
    SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_READ_ONLY, SQLSTATE_SYNTAX_ERROR, SqlAction, SqlGuardError,
    analyze as analyze_sql,
};

use arrow_array::RecordBatch;
use futures::{Stream, StreamExt};
use std::{future::Future, pin::Pin, sync::Arc, time::Instant};
use tl_api::TelemetryReport;
use tl_core::{Error, Result, Set, invalid};
use tl_run::{CommitId, Scope};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// What one gateway session may use. Zero means no limit, except for time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Quotas {
    pub max_query_rows: u64,
    pub max_query_bytes: u64,
    pub query_timeout_ms: u64,
    pub max_concurrent_queries: u32,
    pub max_qps: u32,
}

impl Default for Quotas {
    fn default() -> Self {
        Self {
            max_query_rows: 10_000,
            max_query_bytes: 32 << 20,
            query_timeout_ms: 15_000,
            max_concurrent_queries: 8,
            max_qps: 100,
        }
    }
}

/// Authenticated read-only gateway session bound to one project and branch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GatewaySession {
    pub principal: String,
    pub project: String,
    pub branch: String,
    /// Optional commit pin for immutable share tokens.
    pub pinned_commit: Option<CommitId>,
    /// When set, queries may only read tables in this allowlist.
    pub allowed_tables: Option<Set<String>>,
    /// What the owner checks again for every query.
    pub scope: Arc<Scope>,
    /// Per-session query budgets enforced on every execution.
    pub quotas: Quotas,
}

/// Abstract read-only backend consumed by the SQL wire and metrics gateways.
pub trait GatewayBackend: Send + Sync + 'static {
    fn authorize(&self, token: &str, database: &str) -> Result<GatewaySession>;

    /// Re-verify that `token` is still active (not revoked) on an open session.
    fn is_valid(&self, token: &str) -> bool;

    fn execute_sql<'a>(
        &'a self,
        session: &'a GatewaySession,
        sql: &'a str,
    ) -> BoxFuture<'a, Result<Vec<RecordBatch>>>;

    fn telemetry<'a>(&'a self, token: Option<&'a str>) -> BoxFuture<'a, Result<TelemetryReport>>;
}

/// Parse a PostgreSQL `database` string of the form `<project>` or `<project>@<branch>`.
pub fn parse_database_target(database: &str) -> Result<(String, String)> {
    let trimmed = database.trim();
    if trimmed.is_empty() {
        return Err(invalid("database name must not be empty"));
    }
    let (project, branch) = match trimmed.split_once('@') {
        Some((p, b)) => (p, b),
        None => (trimmed, "main"),
    };
    if project.is_empty() || !project.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b)) {
        return Err(invalid("invalid project name in database parameter"));
    }
    if branch.is_empty()
        || branch.starts_with("failed/")
        || branch.contains("..")
        || branch.bytes().any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
    {
        return Err(invalid("invalid branch name in database parameter"));
    }
    Ok((project.to_owned(), branch.to_owned()))
}

/// Drain a record-batch stream while enforcing row, byte, and deadline budgets.
pub async fn collect_bounded_batches<St>(
    stream: &mut St,
    quotas: &Quotas,
    deadline: Instant,
) -> Result<Vec<RecordBatch>>
where
    St: Stream<Item = Result<RecordBatch>> + Unpin,
{
    let mut batches = Vec::new();
    let mut total_rows = 0u64;
    let mut total_bytes = 0u64;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(Error::Runtime("query timed out".into()));
        }
        let next = tokio::time::timeout(remaining, stream.next())
            .await
            .map_err(|_| Error::Runtime("query timed out".into()))?;
        let Some(item) = next else { break };
        let batch = item?;
        total_rows = total_rows.saturating_add(batch.num_rows() as u64);
        if quotas.max_query_rows > 0 && total_rows > quotas.max_query_rows {
            return Err(Error::Runtime(format!(
                "query row budget exceeded ({total_rows} > {})",
                quotas.max_query_rows
            )));
        }
        total_bytes = total_bytes.saturating_add(batch.get_array_memory_size() as u64);
        if quotas.max_query_bytes > 0 && total_bytes > quotas.max_query_bytes {
            return Err(Error::Runtime(format!(
                "query byte budget exceeded ({total_bytes} > {})",
                quotas.max_query_bytes
            )));
        }
        batches.push(batch);
    }
    Ok(batches)
}

/// Verify already-materialized batches satisfy `quotas` row and byte budgets.
pub fn enforce_batch_budgets(batches: &[RecordBatch], quotas: &Quotas) -> Result<()> {
    let mut total_rows = 0u64;
    let mut total_bytes = 0u64;
    for batch in batches {
        total_rows = total_rows.saturating_add(batch.num_rows() as u64);
        if quotas.max_query_rows > 0 && total_rows > quotas.max_query_rows {
            return Err(Error::Runtime(format!(
                "query row budget exceeded ({total_rows} > {})",
                quotas.max_query_rows
            )));
        }
        total_bytes = total_bytes.saturating_add(batch.get_array_memory_size() as u64);
        if quotas.max_query_bytes > 0 && total_bytes > quotas.max_query_bytes {
            return Err(Error::Runtime(format!(
                "query byte budget exceeded ({total_bytes} > {})",
                quotas.max_query_bytes
            )));
        }
    }
    Ok(())
}
