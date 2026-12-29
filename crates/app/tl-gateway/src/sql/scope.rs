//! Limits of a session to some tables and to one version.
use tl_sql::PreparedQuery;

use super::guard::SqlGuardError;
use super::lexer::Token;
use crate::session::GatewaySession;

/// Refuse tables and versions that the session may not read.
pub(super) fn enforce(
    tokens: &[Token<'_>],
    query: &PreparedQuery,
    session: &GatewaySession,
) -> Result<(), SqlGuardError> {
    let pin = session.pinned_commit.as_deref();
    // The backend reads the pinned commit under both names.
    let own =
        |qualifier: Option<&str>| qualifier.is_none_or(|name| name == session.branch || Some(name) == pin);
    if pin.is_some() {
        let version = ["FOR", "VERSION", "AS", "OF"];
        if tokens.windows(4).any(|four| four.iter().zip(version).all(|(token, word)| token.is_word(word))) {
            return Err(SqlGuardError::permission(
                "pinned share token cannot query historical versions with FOR VERSION AS OF",
            ));
        }
        for (qualifier, table) in query.tables() {
            if let Some(name) = qualifier.filter(|_| !own(qualifier)) {
                return Err(SqlGuardError::permission(format!(
                    "pinned share token cannot access branch/version '{name}'"
                )));
            }
            // Tables of a project are named `<file>:<name>`. All others describe the store as it is now, such as
            // its refs, pins and workers, whatever version a query reads.
            if !table.contains(':') {
                return Err(SqlGuardError::permission(format!(
                    "pinned share token cannot read system table '{table}'"
                )));
            }
        }
    }
    let Some(allowed) = &session.allowed_tables else { return Ok(()) };
    for (qualifier, table) in query.tables() {
        let full = qualifier.map_or_else(|| table.to_owned(), |name| format!("{name}.{table}"));
        if !allowed.contains(&full) && !(own(qualifier) && allowed.contains(table)) {
            return Err(SqlGuardError::permission(format!(
                "table '{full}' is outside the authorized token scope"
            )));
        }
    }
    Ok(())
}
