//! What a client prepared on its connection, and the transaction that it is in.
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tl_api::{Parameters, Scalar};
use tl_core::Map;

use super::messages::{Bind, Parse, Target};
use super::params;
use super::query::Outcome;
use super::refusal::Refusal;
use super::rows::Rows;
use crate::session::GatewaySession;
use crate::sql::{Setup, analyze, casts};

/// More than drivers keep by default, which is up to 256 for each connection.
const MAX_STATEMENTS: usize = 256;
const MAX_PORTALS: usize = 64;
/// Names, statements, columns, types, formats and values that a connection holds. Rows have a budget of their own.
const MAX_PREPARED_BYTES: usize = 4 << 20;

/// What a statement did since it was prepared.
#[derive(Default)]
pub(super) struct Past {
    /// Whether it ran. Preparing it already counted as the first query.
    pub ran: bool,
    /// Types of its columns, as the client knows them.
    pub described: Option<Vec<u32>>,
}

pub(super) struct Statement {
    pub sql: String,
    pub types: Vec<u32>,
    past: Mutex<Past>,
}

impl Statement {
    pub fn past(&self) -> MutexGuard<'_, Past> {
        self.past.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn bytes(&self) -> usize {
        let described = self.past().described.as_ref().map_or(0, Vec::len);
        self.sql.len() + size_of::<u32>() * (self.types.len() + described)
    }
}

/// How far a portal is.
pub(super) enum Progress {
    Bound,
    Open(Outcome<Rows>),
    /// It had rows, but the token may read something else since then.
    Stale,
}

pub(super) struct Portal {
    pub statement: Arc<Statement>,
    pub parameters: Parameters,
    pub binary: Vec<bool>,
    pub progress: Progress,
}

impl Portal {
    fn bytes(&self) -> usize {
        let text = self.parameters.positional.iter().map(|value| match value {
            Scalar::Text(text) => text.len(),
            _ => 0,
        });
        let columns = match &self.progress {
            Progress::Open(Outcome::Rows(rows)) => rows.columns_held(),
            _ => 0,
        };
        text.sum::<usize>() + size_of_val(&*self.parameters.positional) + self.binary.len() + columns
    }
}

/// The state of a connection between messages.
#[derive(Default)]
pub(super) struct Prepared {
    /// What the client could read when it last used any of this.
    session: Option<GatewaySession>,
    /// Whether it began a transaction. Portals live until its end.
    transaction: bool,
    statements: Map<String, Arc<Statement>>,
    portals: Map<String, Portal>,
}

fn full(what: &str) -> Refusal {
    Refusal::new("53400", format!("too many {what} on this connection, close some first"))
}

impl Prepared {
    /// Drop all rows that were read when the token allowed something else.
    pub fn authorize(&mut self, session: &GatewaySession) {
        if self.session.as_ref().is_some_and(|before| before.reads_like(session)) {
            return;
        }
        for portal in self.portals.values_mut() {
            if let Progress::Open(Outcome::Rows(_)) = portal.progress {
                portal.progress = Progress::Stale;
            }
        }
        self.session = Some(session.clone());
    }

    /// Do what a statement about the session says.
    pub fn apply(&mut self, setup: Setup) {
        match setup {
            Setup::Begin | Setup::Start => self.transaction = true,
            Setup::Commit | Setup::Rollback => {
                self.transaction = false;
                self.portals.clear();
            }
            Setup::Discard => {
                self.statements.clear();
                self.portals.clear();
            }
            Setup::Set | Setup::Reset => {}
        }
    }

    /// Whether the client is in a transaction that it began. Any other ends now, and its portals with it.
    pub fn settle(&mut self) -> bool {
        if !self.transaction {
            self.portals.clear();
        }
        self.transaction
    }

    /// A simple query replaces what has no name.
    pub fn forget_unnamed(&mut self) {
        self.statements.remove("");
        self.portals.remove("");
    }

    /// Memory of the rows of all portals.
    pub fn held_rows(&self) -> u64 {
        let held = self.portals.values().map(|portal| match &portal.progress {
            Progress::Open(Outcome::Rows(rows)) => rows.held(),
            _ => 0,
        });
        held.sum()
    }

    /// Refuse to keep this many more bytes, if they are too many together with what is here.
    pub fn admit(&self, bytes: usize) -> std::result::Result<(), Refusal> {
        // A portal keeps its statement, also after another one took its name.
        let bound = self.portals.values().map(|portal| &portal.statement);
        let mut statements: Vec<_> = self.statements.values().chain(bound).collect();
        statements.sort_unstable_by_key(|statement| Arc::as_ptr(statement));
        statements.dedup_by_key(|statement| Arc::as_ptr(statement));
        let names = self.statements.keys().chain(self.portals.keys()).map(String::len);
        let statements = statements.into_iter().map(|statement| statement.bytes());
        let held: usize = names.chain(statements).chain(self.portals.values().map(Portal::bytes)).sum();
        if held + bytes > MAX_PREPARED_BYTES {
            let message = "too much is prepared on this connection, close some of it first";
            return Err(Refusal::new("53200", message));
        }
        Ok(())
    }

    /// Remember the columns that a client is about to be told.
    pub fn describe(&self, statement: &Statement, types: Vec<u32>) -> std::result::Result<(), Refusal> {
        let before = statement.past().described.as_ref().map_or(0, Vec::len);
        self.admit(size_of::<u32>() * types.len().saturating_sub(before))?;
        statement.past().described = Some(types);
        Ok(())
    }

    pub fn statement(&self, name: &str) -> std::result::Result<&Arc<Statement>, Refusal> {
        let missing = || Refusal::new("26000", format!("prepared statement \"{name}\" does not exist"));
        self.statements.get(name).ok_or_else(missing)
    }

    pub fn portal(&mut self, name: &str) -> std::result::Result<&mut Portal, Refusal> {
        let missing = || Refusal::new("34000", format!("portal \"{name}\" does not exist"));
        self.portals.get_mut(name).ok_or_else(missing)
    }

    pub fn parse(&mut self, parse: Parse, session: &GatewaySession) -> std::result::Result<(), Refusal> {
        let Parse { name, sql, types } = parse;
        if name.is_empty() {
            self.statements.remove("");
        } else if self.statements.contains_key(&name) {
            return Err(Refusal::new("42P05", format!("prepared statement \"{name}\" already exists")));
        }
        if self.statements.len() >= MAX_STATEMENTS {
            return Err(full("prepared statements"));
        }
        let types = params::types(&types, &casts(&sql)?);
        let statement = Statement { sql, types, past: Mutex::default() };
        self.admit(name.len() + statement.bytes())?;
        analyze(&statement.sql, &params::samples(&statement.types), session)?;
        self.statements.insert(name, Arc::new(statement));
        Ok(())
    }

    pub fn bind(&mut self, bind: Bind) -> std::result::Result<(), Refusal> {
        let statement = self.statement(&bind.statement)?.clone();
        if bind.portal.is_empty() {
            self.portals.remove("");
        } else if self.portals.contains_key(&bind.portal) {
            return Err(Refusal::new("42P03", format!("portal \"{}\" already exists", bind.portal)));
        }
        if self.portals.len() >= MAX_PORTALS {
            return Err(full("portals"));
        }
        let (expected, given) = (statement.types.len(), bind.parameters.len());
        if expected != given {
            let message = format!("the statement has {expected} parameters, not {given}");
            return Err(Refusal::new("08P01", message));
        }
        let formats = &bind.binary_parameters;
        if formats.len() > 1 && formats.len() != given {
            let message = format!("{} parameter formats for {given} parameters", formats.len());
            return Err(Refusal::new("08P01", message));
        }
        let mut positional = Vec::with_capacity(given);
        for (at, (value, oid)) in bind.parameters.iter().zip(&statement.types).enumerate() {
            let binary = formats.get(if formats.len() == 1 { 0 } else { at }).copied().unwrap_or_default();
            positional.push(match value {
                Some(value) => params::decode(*oid, binary, value).map_err(|refusal| Refusal {
                    message: format!("${}: {}", at + 1, refusal.message),
                    ..refusal
                })?,
                None => Scalar::Null,
            });
        }
        let portal = Portal {
            statement,
            parameters: Parameters { positional, ..Default::default() },
            binary: bind.binary_results,
            progress: Progress::Bound,
        };
        self.admit(bind.portal.len() + portal.bytes())?;
        self.portals.insert(bind.portal, portal);
        Ok(())
    }

    /// Closing what does not exist is no error.
    pub fn close(&mut self, target: &Target) {
        match target {
            Target::Portal(name) => drop(self.portals.remove(name)),
            Target::Statement(name) => {
                if let Some(closed) = self.statements.remove(name) {
                    self.portals.retain(|_, portal| !Arc::ptr_eq(&portal.statement, &closed));
                }
            }
        }
    }
}
