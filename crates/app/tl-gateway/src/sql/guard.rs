//! Admits one read-only statement. `tl_sql` parses it, so nothing gets through that the engine reads otherwise.
use tl_api::{Parameters, Query};
use tl_core::Error;
use tl_sql::PreparedQuery;

use super::lexer::{Token, tokenize};
use super::scope;
use super::setup::{Setup, setup};
use crate::session::GatewaySession;

pub(crate) const SQLSTATE_READ_ONLY: &str = "25006";
pub(crate) const SQLSTATE_INSUFFICIENT_PRIVILEGE: &str = "42501";
pub(crate) const SQLSTATE_SYNTAX_ERROR: &str = "42601";
pub(crate) const SQLSTATE_UNDEFINED_PARAMETER: &str = "42P02";
pub(crate) const SQLSTATE_UNSUPPORTED: &str = "0A000";

/// The version that clients of the PostgreSQL protocol see.
pub(crate) const SERVER_VERSION: &str = "16.0 (Tensorlane)";

/// Settings that clients ask for when they connect.
const SETTINGS: [(&str, &str); 9] = [
    ("server_version", SERVER_VERSION),
    ("server_version_num", "160000"),
    ("transaction_isolation", "read committed"),
    ("standard_conforming_strings", "on"),
    ("client_encoding", "UTF8"),
    ("server_encoding", "UTF8"),
    ("DateStyle", "ISO, MDY"),
    ("search_path", "public"),
    ("transaction_read_only", "on"),
];

/// Options of `EXPLAIN (...)` that only change how a plan looks. `ANALYZE` would run the query.
const EXPLAIN_OPTIONS: [&str; 12] =
    ["FORMAT", "TEXT", "XML", "JSON", "YAML", "VERBOSE", "COSTS", "SETTINGS", "TRUE", "FALSE", "ON", "OFF"];

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SqlGuardError {
    pub sqlstate: &'static str,
    pub message: String,
}

impl SqlGuardError {
    pub(crate) fn read_only(message: impl Into<String>) -> Self {
        Self { sqlstate: SQLSTATE_READ_ONLY, message: message.into() }
    }

    pub(crate) fn permission(message: impl Into<String>) -> Self {
        Self { sqlstate: SQLSTATE_INSUFFICIENT_PRIVILEGE, message: message.into() }
    }

    pub(crate) fn syntax(message: impl Into<String>) -> Self {
        Self { sqlstate: SQLSTATE_SYNTAX_ERROR, message: message.into() }
    }

    pub(crate) fn parameter(message: impl Into<String>) -> Self {
        Self { sqlstate: SQLSTATE_UNDEFINED_PARAMETER, message: message.into() }
    }

    pub(crate) fn unsupported(message: impl Into<String>) -> Self {
        Self { sqlstate: SQLSTATE_UNSUPPORTED, message: message.into() }
    }
}

impl From<SqlGuardError> for Error {
    fn from(error: SqlGuardError) -> Self {
        match error.sqlstate {
            SQLSTATE_SYNTAX_ERROR | SQLSTATE_UNDEFINED_PARAMETER | SQLSTATE_UNSUPPORTED => {
                Error::Definition(error.message)
            }
            _ => Error::PermissionDenied(error.message),
        }
    }
}

/// What to do with a statement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SqlAction {
    /// Nothing but whitespace and comments.
    Empty,
    /// A question about the server, which the gateway answers itself.
    Probe { column: &'static str, value: String },
    /// Something about the session, which reads and changes no data.
    Session(Setup),
    /// A read-only query, in the form in which the engine may run it.
    Query { statement: String },
}

/// The statements between the semicolons of a simple query. Each of them still has to be checked.
pub(crate) fn statements(sql: &str) -> Result<Vec<&str>, SqlGuardError> {
    let tokens = tokenize(sql)?;
    let parts = tokens.split(|token| token.text == ";");
    Ok(parts.filter_map(|part| Some(&sql[part.first()?.start..part.last()?.end()])).collect())
}

/// Check a statement against what the session may read. The statement that this returns stays the same if it is
/// checked again. Values of parameters are never read as SQL.
pub(crate) fn analyze(
    sql: &str,
    parameters: &Parameters,
    session: &GatewaySession,
) -> Result<SqlAction, SqlGuardError> {
    let mut tokens = tokenize(sql)?;
    while tokens.last().is_some_and(|token| token.text == ";") {
        tokens.pop();
    }
    if tokens.is_empty() {
        return Ok(SqlAction::Empty);
    }
    if let Some(probe) = probe(&tokens, session) {
        return Ok(probe);
    }
    if let Some(setup) = setup(&tokens)? {
        return Ok(SqlAction::Session(setup));
    }
    let statement = without_explain_options(sql, &tokens)?;
    let query = parse(&statement, parameters, &tokens[0])?;
    scope::enforce(&tokens, &query, session)?;
    Ok(SqlAction::Query { statement })
}

fn parse(
    statement: &str,
    parameters: &Parameters,
    first: &Token<'_>,
) -> Result<PreparedQuery, SqlGuardError> {
    let query = Query { statement: statement.to_owned(), parameters: parameters.clone() };
    PreparedQuery::parse(&query).map_err(|error| {
        let query = first.text == "(" || ["SELECT", "WITH", "EXPLAIN"].iter().any(|word| first.is_word(word));
        // `tl_sql` marks the errors of its parser like this. A query that parses but writes is no typo.
        let unparsed = matches!(&error, Error::Definition(message) if message.starts_with("SQL: "));
        let unbound = matches!(&error, Error::Definition(message) if message.ends_with("SQL parameter")
            || message.contains("SQL parameter $") || message.contains("SQL parameter ?"));
        let kind = match (query && unparsed, unbound) {
            (true, _) => SqlGuardError::syntax,
            (_, true) => SqlGuardError::parameter,
            _ => SqlGuardError::read_only,
        };
        kind(error.to_string())
    })
}

/// The engine knows no options of `EXPLAIN`, and the harmless ones only format its result.
fn without_explain_options(sql: &str, tokens: &[Token<'_>]) -> Result<String, SqlGuardError> {
    let [explain, open, options @ ..] = tokens else { return Ok(sql.to_owned()) };
    if !explain.is_word("EXPLAIN") || open.text != "(" {
        return Ok(sql.to_owned());
    }
    // This may also be a query in parentheses.
    if options
        .first()
        .is_some_and(|token| token.text == "(" || token.is_word("SELECT") || token.is_word("WITH"))
    {
        return Ok(sql.to_owned());
    }
    let close = options.iter().position(|token| token.text == ")");
    let close = close.ok_or_else(|| SqlGuardError::syntax("unclosed EXPLAIN option list"))?;
    let harmless =
        |token: &Token<'_>| token.text == "," || EXPLAIN_OPTIONS.iter().any(|option| token.is_word(option));
    if !options[..close].iter().all(harmless) {
        return Err(SqlGuardError::read_only("EXPLAIN option is not permitted in read-only SQL gateway"));
    }
    Ok(format!("EXPLAIN {}", sql[options[close].end()..].trim_start()))
}

fn probe(tokens: &[Token<'_>], session: &GatewaySession) -> Option<SqlAction> {
    let (column, value) = match tokens {
        [show, setting] if show.is_word("SHOW") => {
            let setting = setting.name()?;
            let (name, value) = SETTINGS.iter().find(|(name, _)| name.eq_ignore_ascii_case(&setting))?;
            (*name, (*value).to_owned())
        }
        [select, function, open, close]
            if select.is_word("SELECT") && open.text == "(" && close.text == ")" =>
        {
            match function.name()?.to_ascii_lowercase().as_str() {
                "version" => ("version", "PostgreSQL 16.0 (Tensorlane read-only SQL gateway)".to_owned()),
                "current_schema" => ("current_schema", "public".to_owned()),
                "current_database" => ("current_database", session.database()),
                _ => return None,
            }
        }
        _ => return None,
    };
    Some(SqlAction::Probe { column, value })
}
