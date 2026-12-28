//! AST-based table-scope and pinned-commit enforcement for read-only gateway
//! sessions, backed by `tl_sql::PreparedQuery`.

use crate::{GatewaySession, sql_guard::SqlGuardError, sql_lexer::Token};
use tl_sql::PreparedQuery;

pub(crate) fn validate_table_scope(
    prepared: &PreparedQuery,
    stmt: &[Token],
    session: &GatewaySession,
) -> Result<(), SqlGuardError> {
    if session.allowed_tables.is_none() && session.pinned_commit.is_none() {
        return Ok(());
    }
    if session.pinned_commit.is_some() && contains_version_as_of(stmt) {
        return Err(SqlGuardError::permission(
            "pinned share token cannot query historical versions with FOR VERSION AS OF",
        ));
    }

    for (qualifier, table) in prepared.tables() {
        if session.pinned_commit.is_some()
            && let Some(qual) = qualifier
            && qual != session.branch
        {
            return Err(SqlGuardError::permission(format!(
                "pinned share token cannot access branch/version '{qual}'"
            )));
        }
        if let Some(allowed) = &session.allowed_tables {
            let full = match qualifier {
                Some(q) => format!("{q}.{table}"),
                None => table.to_owned(),
            };
            let branch_ok = qualifier.is_none_or(|q| q == session.branch);
            let permitted = allowed.contains(&full) || (branch_ok && allowed.contains(table));
            if !permitted {
                return Err(SqlGuardError::permission(format!(
                    "table '{full}' is outside the authorized token scope"
                )));
            }
        }
    }
    Ok(())
}

fn contains_version_as_of(stmt: &[Token]) -> bool {
    stmt.windows(4)
        .any(|w| w[0].is_word("FOR") && w[1].is_word("VERSION") && w[2].is_word("AS") && w[3].is_word("OF"))
}
