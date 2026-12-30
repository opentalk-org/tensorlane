//! Runs statements for one client, whichever protocol it uses for them.
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{RecordBatch, StringArray};
use tl_api::Query;
use tl_core::{Result, runtime};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::time::timeout;

use super::cancel::Cancellable;
use super::codec;
use super::connection::{Connection, Server};
use super::prepared::Prepared;
use super::refusal::Refusal;
use super::rows::Rows;
use crate::backend::GatewayBackend;
use crate::limits::TokenUsage;
use crate::session::{GatewaySession, enforce_batch_budgets, timed_out};
use crate::sql::{Setup, SqlAction, analyze, statements};

/// Who asks, on which connection.
pub(super) struct User {
    pub token: String,
    pub database: String,
    pub usage: Arc<TokenUsage>,
    pub connection: Cancellable,
}

/// What a statement gives.
pub(super) enum Outcome<R> {
    /// There is no statement.
    Nothing,
    /// It is about the session, and takes effect once the client executes it.
    Session(Setup),
    Rows(R),
}

impl User {
    /// Count one more query. Even a statement that reads nothing has to be parsed.
    pub fn count(&self, session: &GatewaySession) -> std::result::Result<(), Refusal> {
        self.usage.count(session.quotas.max_qps).map_err(|limit| Refusal::new("53300", limit))
    }

    /// The statements of a simple query, once all of them are allowed. This counts the first one, and each other one
    /// counts when it runs.
    fn check<'q>(
        &self,
        sql: &'q str,
        session: &GatewaySession,
    ) -> std::result::Result<Vec<&'q str>, Refusal> {
        self.count(session)?;
        let statements = statements(sql)?;
        for statement in &statements {
            analyze(statement, &Default::default(), session)?;
        }
        Ok(statements)
    }
}

impl<B: GatewayBackend> Server<B> {
    /// Reply to a simple query, which can have several statements. None of them runs unless all are allowed. Returns
    /// whether the client is still welcome. Only a lost connection is an error here.
    pub async fn answer<S>(
        &self,
        client: &mut Connection<S>,
        user: &User,
        prepared: &mut Prepared,
        sql: &str,
    ) -> Result<bool>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        prepared.forget_unnamed();
        let mut checked = None;
        loop {
            // The token may allow less than before, or nothing any more.
            let session = match self.authorize(&user.token, &user.database).await {
                Ok(session) => session,
                Err(refusal) => return client.error(&refusal).map(|()| false),
            };
            let left = match &mut checked {
                Some(left) => match user.count(&session) {
                    Ok(()) => left,
                    Err(refusal) => return client.error(&refusal).map(|()| true),
                },
                None => match user.check(sql, &session) {
                    Ok(statements) if statements.is_empty() => {
                        return codec::signal(&mut client.out, b'I').map(|()| true);
                    }
                    Ok(statements) => checked.insert(statements.into_iter()),
                    Err(refusal) => return client.error(&refusal).map(|()| true),
                },
            };
            let statement = left.next().unwrap_or_default().to_owned();
            let query = Query { statement, parameters: Default::default() };
            if let Err(refusal) = self.reply(client, &session, user, prepared, &query).await? {
                return client.error(&refusal).map(|()| true);
            }
            if left.len() == 0 {
                return Ok(true);
            }
        }
    }

    /// Reply to one statement.
    async fn reply<S>(
        &self,
        client: &mut Connection<S>,
        session: &GatewaySession,
        user: &User,
        prepared: &mut Prepared,
        query: &Query,
    ) -> Result<std::result::Result<(), Refusal>>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let batches = match self.run(session, user, query).await {
            Ok(Outcome::Rows(batches)) => batches,
            Ok(Outcome::Session(setup)) => {
                prepared.apply(setup);
                return codec::complete(&mut client.out, setup.tag()).map(Ok);
            }
            Ok(Outcome::Nothing) => return Ok(Ok(())),
            Err(refusal) => return Ok(Err(refusal)),
        };
        let started = Rows::new(batches, &[], session.quotas.max_query_bytes)
            .and_then(|rows| rows.describe(&mut client.out).map(|()| rows));
        match started {
            Ok(mut rows) => client.rows(&mut rows, 0).await,
            Err(error) => Ok(Err(error.into())),
        }
    }

    /// The result of one statement.
    pub async fn run(
        &self,
        session: &GatewaySession,
        user: &User,
        query: &Query,
    ) -> std::result::Result<Outcome<Vec<RecordBatch>>, Refusal> {
        let quotas = &session.quotas;
        let statement = match analyze(&query.statement, &query.parameters, session)? {
            SqlAction::Query { statement } => statement,
            SqlAction::Empty => return Ok(Outcome::Nothing),
            SqlAction::Session(setup) => return Ok(Outcome::Session(setup)),
            SqlAction::Probe { column, value } => {
                let value = Arc::new(StringArray::from(vec![value]));
                let row = RecordBatch::try_from_iter([(column, value as _)]).map_err(runtime)?;
                return Ok(Outcome::Rows(vec![row]));
            }
        };
        let query = Query { statement, parameters: query.parameters.clone() };
        let permit = user.usage.admit(quotas.max_concurrent_queries);
        let permit = permit.map_err(|limit| Refusal::new("53300", limit))?;
        let limit = Duration::from_millis(quotas.query_timeout_ms.max(1));
        let running = timeout(limit, self.backend.execute_sql(session, &query, permit));
        let Some(result) = user.connection.run(running).await else {
            return Err(Refusal::new("57014", "canceling statement due to user request"));
        };
        let batches = result.map_err(|_| timed_out())??;
        // Other backends may not count.
        enforce_batch_budgets(&batches, quotas)?;
        Ok(Outcome::Rows(batches))
    }
}
