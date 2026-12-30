//! The extended protocol, whose steps clients send one by one.
use tl_api::Query;
use tl_core::Result;
use tokio::io::{AsyncRead, AsyncWrite};

use super::codec;
use super::connection::{Connection, Server};
use super::messages::{ClientMessage, Target};
use super::params;
use super::prepared::{Prepared, Progress, Statement};
use super::query::{Outcome, User};
use super::refusal::Refusal;
use super::rows::Rows;
use crate::backend::GatewayBackend;
use crate::session::GatewaySession;
use crate::sql::{SqlAction, analyze, without_rows};

impl<B: GatewayBackend> Server<B> {
    /// One step of the extended protocol. Only a lost connection is the outer error.
    pub async fn extended<S>(
        &self,
        client: &mut Connection<S>,
        session: &GatewaySession,
        user: &User,
        prepared: &mut Prepared,
        message: ClientMessage,
    ) -> Result<std::result::Result<(), Refusal>>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        prepared.authorize(session);
        let done = match message {
            ClientMessage::Parse(parse) => {
                user.count(session).and_then(|()| prepared.parse(parse, session)).map(|()| b'1')
            }
            ClientMessage::Bind(bind) => prepared.bind(bind).map(|()| b'2'),
            ClientMessage::Close(target) => {
                prepared.close(&target);
                Ok(b'3')
            }
            ClientMessage::Describe(Target::Statement(name)) => {
                let statement = prepared.statement(&name).cloned();
                return Ok(match statement {
                    Ok(statement) => self.describe(client, session, user, prepared, &statement).await,
                    Err(refusal) => Err(refusal),
                });
            }
            ClientMessage::Describe(Target::Portal(name)) => {
                return Ok(match self.open(session, user, prepared, &name).await {
                    Ok(Outcome::Rows(rows)) => rows.describe(&mut client.out).map_err(Refusal::from),
                    Ok(Outcome::Nothing | Outcome::Session(_)) => {
                        codec::signal(&mut client.out, b'n').map_err(Refusal::from)
                    }
                    Err(refusal) => Err(refusal),
                });
            }
            ClientMessage::Execute { portal, max_rows } => {
                return match self.open(session, user, prepared, &portal).await {
                    Ok(Outcome::Rows(rows)) => client.rows(rows, max_rows).await,
                    Ok(Outcome::Session(setup)) => {
                        prepared.apply(setup);
                        codec::complete(&mut client.out, setup.tag()).map(Ok)
                    }
                    Ok(Outcome::Nothing) => codec::signal(&mut client.out, b'I').map(Ok),
                    Err(refusal) => Ok(Err(refusal)),
                };
            }
            _ => Err(Refusal::new("08P01", "unexpected message")),
        };
        match done {
            Ok(tag) => codec::signal(&mut client.out, tag).map(Ok),
            Err(refusal) => Ok(Err(refusal)),
        }
    }

    /// Tell the parameters and columns of a statement that has no values yet.
    async fn describe<S>(
        &self,
        client: &mut Connection<S>,
        session: &GatewaySession,
        user: &User,
        prepared: &Prepared,
        statement: &Statement,
    ) -> std::result::Result<(), Refusal> {
        let parameters = params::samples(&statement.types);
        let sql = match analyze(&statement.sql, &parameters, session)? {
            SqlAction::Query { statement } => without_rows(&statement)?,
            SqlAction::Empty | SqlAction::Probe { .. } | SqlAction::Session(_) => statement.sql.clone(),
        };
        self.count(session, user, statement)?;
        let found = self.run(session, user, &Query { statement: sql, parameters }).await?;
        // The answer has two messages, and a client that gets an error gets neither.
        let start = client.out.len();
        let tell = || {
            codec::parameter_types(&mut client.out, &statement.types)?;
            let Outcome::Rows(batches) = found else { return Ok(codec::signal(&mut client.out, b'n')?) };
            let rows = Rows::new(batches, &[], 0)?;
            rows.describe(&mut client.out)?;
            prepared.describe(statement, rows.types())
        };
        let told = tell();
        if told.is_err() {
            client.out.truncate(start);
        }
        told
    }

    fn count(
        &self,
        session: &GatewaySession,
        user: &User,
        statement: &Statement,
    ) -> std::result::Result<(), Refusal> {
        if std::mem::replace(&mut statement.past().ran, true) { user.count(session) } else { Ok(()) }
    }

    /// What a portal gives. Its query runs when somebody first asks for that.
    async fn open<'p>(
        &self,
        session: &GatewaySession,
        user: &User,
        prepared: &'p mut Prepared,
        name: &str,
    ) -> std::result::Result<Outcome<&'p mut Rows>, Refusal> {
        let held = prepared.held_rows();
        let portal = prepared.portal(name)?;
        let sql = &portal.statement.sql;
        if let Progress::Bound = portal.progress {
            self.count(session, user, &portal.statement)?;
            let query = Query { statement: sql.clone(), parameters: portal.parameters.clone() };
            let limit = session.quotas.max_query_bytes;
            let outcome = match self.run(session, user, &query).await? {
                Outcome::Nothing => Outcome::Nothing,
                Outcome::Session(setup) => Outcome::Session(setup),
                Outcome::Rows(batches) => {
                    let formats = |error| Refusal { sqlstate: "08P01", ..Refusal::from(error) };
                    let rows = Rows::new(batches, &portal.binary, limit).map_err(formats)?;
                    // The client reads values as what it was told before, for example with fewer bytes.
                    if portal.statement.past().described.as_ref().is_some_and(|types| *types != rows.types())
                    {
                        let message = "cached plan must not change result type, prepare the statement again";
                        return Err(Refusal::new("0A000", message));
                    }
                    if limit > 0 && held.saturating_add(rows.held()) > limit {
                        let message = "query byte budget exceeded by all open portals together";
                        return Err(Refusal::new("54000", message));
                    }
                    prepared.admit(rows.columns_held())?;
                    Outcome::Rows(rows)
                }
            };
            prepared.portal(name)?.progress = Progress::Open(outcome);
        } else if let Err(refusal) = analyze(sql, &portal.parameters, session) {
            // Rows that are already here need the same permission as those that a query would read now.
            portal.progress = Progress::Stale;
            return Err(refusal.into());
        }
        match &mut prepared.portal(name)?.progress {
            Progress::Open(Outcome::Rows(rows)) => Ok(Outcome::Rows(rows)),
            Progress::Open(Outcome::Session(setup)) => Ok(Outcome::Session(*setup)),
            Progress::Open(Outcome::Nothing) | Progress::Bound => Ok(Outcome::Nothing),
            Progress::Stale => {
                let message = "the token may read something else than before, run the query again";
                Err(Refusal::new("55000", message))
            }
        }
    }
}
