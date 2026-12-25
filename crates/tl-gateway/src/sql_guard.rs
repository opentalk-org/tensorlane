//! Strict read-only SQL guard and probe matcher backed by `tl_sql::PreparedQuery::parse`.
//! Runs before any query reaches the coordinator or DataFusion engine.

use crate::{
    GatewaySession,
    sql_lexer::{Token, tokenize},
    sql_scope::validate_table_scope,
};
use tl_api::Query;
use tl_core::Error;
use tl_sql::PreparedQuery;

/// PostgreSQL SQLSTATE codes returned by the guard.
pub const SQLSTATE_READ_ONLY: &str = "25006";
pub const SQLSTATE_INSUFFICIENT_PRIVILEGE: &str = "42501";
pub const SQLSTATE_SYNTAX_ERROR: &str = "42601";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqlGuardError {
    pub sqlstate: &'static str,
    pub message: String,
}

impl SqlGuardError {
    pub fn read_only(msg: impl Into<String>) -> Self {
        Self { sqlstate: SQLSTATE_READ_ONLY, message: msg.into() }
    }

    pub fn permission(msg: impl Into<String>) -> Self {
        Self { sqlstate: SQLSTATE_INSUFFICIENT_PRIVILEGE, message: msg.into() }
    }

    pub fn syntax(msg: impl Into<String>) -> Self {
        Self { sqlstate: SQLSTATE_SYNTAX_ERROR, message: msg.into() }
    }
}

impl From<SqlGuardError> for Error {
    fn from(err: SqlGuardError) -> Self {
        match err.sqlstate {
            SQLSTATE_INSUFFICIENT_PRIVILEGE | SQLSTATE_READ_ONLY => Error::PermissionDenied(err.message),
            _ => Error::Definition(err.message),
        }
    }
}

/// Result of inspecting an incoming SQL wire statement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SqlAction {
    /// Empty or comment-only input (`EmptyQueryResponse`).
    Empty,
    /// Benign read-only PostgreSQL client probe answered directly by the gateway.
    Probe { column: &'static str, value: String },
    /// Validated read-only query allowed to execute on the backend.
    Query,
}

/// Analyze `sql` against read-only rules and `session` table/commit scope.
pub fn analyze(sql: &str, session: &GatewaySession) -> Result<SqlAction, SqlGuardError> {
    let tokens = tokenize(sql)?;
    let stmt = strip_single_statement(&tokens)?;
    if stmt.is_empty() {
        return Ok(SqlAction::Empty);
    }
    if let Some(probe) = match_probe(stmt, session) {
        return Ok(probe);
    }
    let parse_sql = strip_safe_explain_options(sql, stmt)?;
    let query = Query { statement: parse_sql.to_owned(), parameters: Default::default() };
    let prepared = PreparedQuery::parse(&query).map_err(|err| SqlGuardError::read_only(err.to_string()))?;
    validate_table_scope(&prepared, stmt, session)?;
    Ok(SqlAction::Query)
}

/// `tl_sql::PreparedQuery::parse` accepts bare `EXPLAIN SELECT`, but rejects
/// PostgreSQL parenthesized options such as `EXPLAIN (FORMAT JSON) SELECT ...`.
/// Strip ONLY a verified read-only `EXPLAIN (<opts>)` prefix so the underlying
/// query still passes full `PreparedQuery::parse` and table-scope enforcement.
fn strip_safe_explain_options<'a>(sql: &'a str, stmt: &[Token]) -> Result<&'a str, SqlGuardError> {
    const SAFE_OPTIONS: &[&str] = &[
        "FORMAT", "TEXT", "XML", "JSON", "YAML", "VERBOSE", "COSTS", "SETTINGS", "TRUE", "FALSE",
        "ON", "OFF",
    ];
    if !stmt[0].is_word("EXPLAIN") || stmt.get(1) != Some(&Token::Punct('(')) {
        return Ok(sql);
    }
    let mut close_idx = None;
    for (idx, tok) in stmt.iter().enumerate().skip(2) {
        match tok {
            Token::Punct(')') => {
                close_idx = Some(idx);
                break;
            }
            Token::Punct(',') => {}
            Token::Word { upper, .. } if SAFE_OPTIONS.contains(&upper.as_str()) => {}
            _ => {
                return Err(SqlGuardError::read_only(
                    "EXPLAIN option is not permitted in read-only SQL gateway",
                ));
            }
        }
    }
    let Some(close_tok) = close_idx else {
        return Err(SqlGuardError::syntax("unclosed EXPLAIN option list"));
    };
    if close_tok + 1 >= stmt.len() {
        return Err(SqlGuardError::read_only("EXPLAIN requires a read-only SELECT"));
    }
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i].is_ascii_whitespace() {
            i += 1;
        } else if bytes[i] == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
        } else if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            let mut depth = 1usize;
            while i < bytes.len() && depth > 0 {
                if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
        } else {
            break;
        }
    }
    let after_kw = i + "EXPLAIN".len();
    let paren_open = sql[after_kw..]
        .find('(')
        .map(|off| after_kw + off)
        .ok_or_else(|| SqlGuardError::syntax("missing EXPLAIN option list"))?;
    let paren_close = sql[paren_open + 1..]
        .find(')')
        .map(|off| paren_open + 1 + off)
        .ok_or_else(|| SqlGuardError::syntax("unclosed EXPLAIN option list"))?;
    Ok(&sql[paren_close + 1..])
}

fn strip_single_statement(tokens: &[Token]) -> Result<&[Token], SqlGuardError> {
    let mut end = tokens.len();
    while end > 0 && tokens[end - 1] == Token::Punct(';') {
        end -= 1;
    }
    let slice = &tokens[..end];
    if slice.contains(&Token::Punct(';')) {
        return Err(SqlGuardError::read_only("multiple SQL statements are not allowed in read-only gateway"));
    }
    Ok(slice)
}

fn match_probe(stmt: &[Token], session: &GatewaySession) -> Option<SqlAction> {
    if stmt.len() == 2 && stmt[0].is_word("SHOW") {
        let param = stmt[1].ident_text()?.to_ascii_lowercase();
        let (column, value) = match param.as_str() {
            "server_version" => ("server_version", "16.0 (Tensorlane)".to_owned()),
            "server_version_num" => ("server_version_num", "160000".to_owned()),
            "transaction_isolation" => ("transaction_isolation", "repeatable read".to_owned()),
            "standard_conforming_strings" => ("standard_conforming_strings", "on".to_owned()),
            "client_encoding" => ("client_encoding", "UTF8".to_owned()),
            "server_encoding" => ("server_encoding", "UTF8".to_owned()),
            "datestyle" => ("DateStyle", "ISO, MDY".to_owned()),
            "search_path" => ("search_path", "public".to_owned()),
            "transaction_read_only" => ("transaction_read_only", "on".to_owned()),
            _ => return None,
        };
        return Some(SqlAction::Probe { column, value });
    }

    if stmt.len() == 4
        && stmt[0].is_word("SELECT")
        && stmt[2] == Token::Punct('(')
        && stmt[3] == Token::Punct(')')
    {
        let func = stmt[1].ident_text()?.to_ascii_lowercase();
        let (column, value) = match func.as_str() {
            "version" => ("version", "PostgreSQL 16.0 (Tensorlane read-only SQL gateway)".into()),
            "current_schema" => ("current_schema", "public".into()),
            "current_database" => ("current_database", format!("{}@{}", session.project, session.branch)),
            _ => return None,
        };
        return Some(SqlAction::Probe { column, value });
    }
    None
}
