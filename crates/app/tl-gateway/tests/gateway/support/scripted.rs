//! A backend whose tokens and answers a test chooses.
use std::sync::{Arc, Mutex};

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use async_trait::async_trait;
use tl_api::{Query, Scalar, TelemetryReport};
use tl_core::{Error, Map, Result};
use tl_gateway::{
    GatewayBackend, GatewayServer, GatewaySession, PgWireConfig, QueryPermit, parse_database_target,
    serve_pgwire,
};

use tokio::sync::{Semaphore, watch};

use super::{anywhere, report::sample_report, soon};

pub struct Scripted {
    sessions: Mutex<Map<String, GatewaySession>>,
    /// Statements that reached this backend.
    executed: watch::Sender<Vec<Query>>,
    /// How many queries of `slow_table` may still end.
    slow: Semaphore,
    telemetry_token: Option<String>,
}

impl Scripted {
    pub fn with(tokens: impl IntoIterator<Item = (&'static str, GatewaySession)>) -> Arc<Self> {
        let sessions = tokens.into_iter().map(|(token, session)| (token.to_owned(), session)).collect();
        Arc::new(Self::new(sessions, None))
    }

    /// One whose telemetry needs a token.
    pub fn with_telemetry_token(token: &str) -> Arc<Self> {
        Arc::new(Self::new(Map::new(), Some(token.to_owned())))
    }

    fn new(sessions: Map<String, GatewaySession>, telemetry_token: Option<String>) -> Self {
        let (executed, slow) = (watch::Sender::default(), Semaphore::new(0));
        Self { sessions: Mutex::new(sessions), executed, slow, telemetry_token }
    }

    pub async fn serve(self: &Arc<Self>) -> GatewayServer {
        serve_pgwire(anywhere(), None, self.clone(), PgWireConfig::default()).await.unwrap()
    }

    /// Change what a token may read.
    pub fn grant(&self, token: &str, session: GatewaySession) {
        self.sessions.lock().unwrap().insert(token.to_owned(), session).unwrap();
    }

    pub fn revoke(&self, token: &str) {
        self.sessions.lock().unwrap().remove(token).unwrap();
    }

    /// Queries that reached this backend.
    pub fn executed(&self) -> usize {
        self.executed.borrow().len()
    }

    pub fn last(&self) -> String {
        self.executed.borrow().last().unwrap().statement.clone()
    }

    /// Values of the last query.
    pub fn values(&self) -> Vec<Scalar> {
        self.executed.borrow().last().unwrap().parameters.positional.clone()
    }

    /// Wait until this many queries reached this backend.
    pub async fn reached(&self, queries: usize) {
        soon("query", self.executed.subscribe().wait_for(|all| all.len() >= queries)).await.unwrap();
    }

    /// Let one query of `slow_table` end.
    pub fn release(&self) {
        self.slow.add_permits(1);
    }
}

#[async_trait]
impl GatewayBackend for Scripted {
    async fn authorize(&self, token: &str, database: &str) -> Result<GatewaySession> {
        let (project, branch) = parse_database_target(database)?;
        if project != "demo" {
            return Err(Error::NotFound(format!("unknown database '{project}'")));
        }
        let session = self.sessions.lock().unwrap().get(token).cloned();
        let session = session.ok_or_else(|| Error::PermissionDenied("invalid password".into()))?;
        Ok(GatewaySession { branch, ..session })
    }

    async fn execute_sql(
        &self,
        session: &GatewaySession,
        query: &Query,
        _permit: QueryPermit,
    ) -> Result<Vec<RecordBatch>> {
        self.executed.send_modify(|all| all.push(query.clone()));
        let sql = &*query.statement;
        if sql.contains("slow_table") {
            self.slow.acquire().await.unwrap().forget();
        }
        if sql.contains("wide_table") {
            return Ok(vec![flags(100, 10_000)]);
        }
        if sql.contains("many_columns") {
            return Ok(vec![flags(10_000, 1)]);
        }
        if sql.contains("odd_name") {
            let column = Arc::new(Int64Array::from(vec![1]));
            return Ok(vec![RecordBatch::try_from_iter([("a\0b", column as _)]).unwrap()]);
        }
        // Its columns change between the description and the query.
        if sql.contains("big_table") || sql.contains("new_table") && sql.ends_with("LIMIT 0") {
            return Ok(vec![numbers([1, 2, 3, 4, 5])]);
        }
        Ok(vec![every_type(&session.branch)])
    }

    async fn telemetry(&self, token: Option<&str>) -> Result<TelemetryReport> {
        if self.telemetry_token.as_deref().is_some_and(|expected| token != Some(expected)) {
            return Err(Error::PermissionDenied("missing or invalid bearer".into()));
        }
        Ok(sample_report())
    }
}

/// Rows with the only column `x`.
pub fn numbers(values: impl IntoIterator<Item = i64>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from_iter_values(values))]).unwrap()
}

/// Columns of flags, which take 1 bit in Arrow and 5 bytes as text.
fn flags(columns: usize, rows: usize) -> RecordBatch {
    let column: ArrayRef = Arc::new(BooleanArray::from(vec![true; rows]));
    RecordBatch::try_from_iter((0..columns).map(|i| (format!("f{i}"), column.clone()))).unwrap()
}

fn every_type(branch: &str) -> RecordBatch {
    let schema = Schema::new(vec![
        Field::new("ok", DataType::Boolean, false),
        Field::new("id", DataType::Int64, false),
        Field::new("score", DataType::Float64, false),
        Field::new("branch", DataType::Utf8, false),
        Field::new("note", DataType::Utf8, true),
        Field::new("raw", DataType::Binary, false),
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), false),
    ]);
    RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(BooleanArray::from(vec![true, false])),
            Arc::new(Int64Array::from(vec![42, 99])),
            Arc::new(Float64Array::from(vec![1.5, 2.25])),
            Arc::new(StringArray::from(vec![branch, branch])),
            Arc::new(StringArray::from(vec![Some("hello"), None])),
            Arc::new(BinaryArray::from_vec(vec![b"\xde\xad\xbe\xef", b"\x00\xff"])),
            Arc::new(TimestampMicrosecondArray::from(vec![0, 1_000_000])),
        ],
    )
    .unwrap()
}
