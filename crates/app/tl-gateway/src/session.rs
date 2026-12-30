//! What an authenticated client may read, and how much of it.
use std::sync::Arc;
use std::time::Instant;

use arrow_array::RecordBatch;
use futures_util::{Stream, StreamExt};
use tl_core::{Error, Result, Set, invalid, runtime};
use tl_run::{CommitId, Scope};

pub(crate) const DEFAULT_BRANCH: &str = "main";

/// What one token may use. Zero means no limit, except for time.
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

/// A client bound to one project and branch, which it can only read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GatewaySession {
    pub principal: String,
    pub project: String,
    pub branch: String,
    /// The only version that the client may read.
    pub pinned_commit: Option<CommitId>,
    /// The only tables that the client may read.
    pub allowed_tables: Option<Set<String>>,
    /// What the engine checks again for every query.
    pub scope: Arc<Scope>,
    pub quotas: Quotas,
}

impl GatewaySession {
    /// The database name that leads to this project and branch.
    pub(crate) fn database(&self) -> String {
        format!("{}@{}", self.project, self.branch)
    }

    /// Whether both may read the same, however much of it.
    pub(crate) fn reads_like(&self, other: &Self) -> bool {
        *self == Self { quotas: self.quotas.clone(), ..other.clone() }
    }
}

/// Refuse a pin that is not a commit ID. The engine could take anything else for a branch, which moves.
pub(crate) fn check_pin(pin: Option<&str>) -> Result<()> {
    let id = |pin: &str| pin.len() == 64 && pin.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    if pin.is_none_or(id) {
        return Ok(());
    }
    Err(invalid("a pinned commit must be a commit ID of 64 lowercase hexadecimal digits"))
}

/// Parse the PostgreSQL database name `<project>` or `<project>@<branch>`.
pub fn parse_database_target(database: &str) -> Result<(String, String)> {
    let database = database.trim();
    let (project, branch) = database.split_once('@').unwrap_or((database, DEFAULT_BRANCH));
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

/// Rows and bytes that a query returned so far.
#[derive(Default)]
struct Usage {
    rows: u64,
    bytes: u64,
}

impl Usage {
    fn add(&mut self, batch: &RecordBatch, quotas: &Quotas) -> Result<()> {
        self.rows = self.rows.saturating_add(batch.num_rows() as u64);
        self.bytes = self.bytes.saturating_add(batch.get_array_memory_size() as u64);
        let limits =
            [("row", self.rows, quotas.max_query_rows), ("byte", self.bytes, quotas.max_query_bytes)];
        match limits.into_iter().find(|(_, used, limit)| *limit > 0 && used > limit) {
            Some((unit, used, limit)) => {
                Err(runtime(format!("query {unit} budget exceeded ({used} > {limit})")))
            }
            None => Ok(()),
        }
    }
}

pub(crate) fn timed_out() -> Error {
    runtime("query timed out")
}

/// Read a stream to its end, unless it exceeds the row or byte budget or the deadline.
pub(crate) async fn collect_bounded_batches<St>(
    stream: &mut St,
    quotas: &Quotas,
    deadline: Instant,
) -> Result<Vec<RecordBatch>>
where
    St: Stream<Item = Result<RecordBatch>> + Unpin,
{
    let mut batches = Vec::new();
    let mut usage = Usage::default();
    loop {
        // A stream that is always ready never lets a timer fire by itself.
        if Instant::now() >= deadline {
            return Err(timed_out());
        }
        let next = tokio::time::timeout_at(deadline.into(), stream.next()).await;
        let Some(batch) = next.map_err(|_| timed_out())?.transpose()? else { return Ok(batches) };
        usage.add(&batch, quotas)?;
        batches.push(batch);
    }
}

/// Check the row and byte budgets for batches that are already in memory.
pub(crate) fn enforce_batch_budgets(batches: &[RecordBatch], quotas: &Quotas) -> Result<()> {
    let mut usage = Usage::default();
    batches.iter().try_for_each(|batch| usage.add(batch, quotas))
}
