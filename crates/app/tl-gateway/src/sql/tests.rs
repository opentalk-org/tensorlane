//! What the read-only guard lets through, and what tokens may name.
use tl_core::Set;
use tl_run::Scope;

use super::guard::{SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_READ_ONLY, SQLSTATE_SYNTAX_ERROR};
use super::{SqlAction, analyze};
use crate::session::{GatewaySession, Quotas};

const PIN: &str = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";

/// A session that may read everything on `main`.
fn session() -> GatewaySession {
    GatewaySession {
        principal: "tester".into(),
        project: "demo".into(),
        branch: "main".into(),
        pinned_commit: None,
        allowed_tables: None,
        scope: Scope::everything(),
        quotas: Quotas::default(),
    }
}

fn scoped_session(tables: &[&str], pinned: Option<&str>) -> GatewaySession {
    GatewaySession {
        pinned_commit: pinned.map(str::to_owned),
        allowed_tables: Some(tables.iter().map(|table| (*table).to_owned()).collect::<Set<_>>()),
        ..session()
    }
}

/// The statement that the engine gets.
fn runs(sql: &str, session: &GatewaySession) -> String {
    match analyze(sql, session) {
        Ok(SqlAction::Query { statement }) => {
            // Whoever checks the statement again runs the same one.
            let again = SqlAction::Query { statement: statement.clone() };
            assert_eq!(analyze(&statement, session).unwrap(), again, "{sql}");
            statement
        }
        other => panic!("{sql} is not a query: {other:?}"),
    }
}

#[track_caller]
fn refused(sql: &str, session: &GatewaySession, sqlstate: &str) {
    let error = analyze(sql, session).expect_err(sql);
    assert_eq!(error.sqlstate, sqlstate, "{sql}: {error:?}");
}

#[test]
fn allows_read_only_queries_and_probes() {
    let s = session();
    assert_eq!(analyze("   -- just a comment\n /* block */ ; ", &s).unwrap(), SqlAction::Empty);
    for (sql, column, value) in [
        ("SHOW server_version", "server_version", "16.0 (Tensorlane)"),
        ("SHOW transaction_isolation;", "transaction_isolation", "repeatable read"),
        ("SELECT version()", "version", "PostgreSQL 16.0 (Tensorlane read-only SQL gateway)"),
        ("SELECT current_schema()", "current_schema", "public"),
        ("SELECT current_database()", "current_database", "demo@main"),
    ] {
        assert_eq!(analyze(sql, &s).unwrap(), SqlAction::Probe { column, value: value.into() });
    }

    // Text may contain keywords and semicolons.
    for sql in [
        "SELECT 1, '; DROP TABLE x;' AS msg;",
        "SELECT $$DELETE FROM t;$$",
        "WITH a AS (SELECT id FROM \"pipeline.tlane:items\") SELECT * FROM a",
        "EXPLAIN SELECT * FROM jobs",
        "(SELECT 1)",
    ] {
        assert_eq!(runs(sql, &s), sql);
    }
    // Clients choose a format for plans, which the engine does not know.
    let plan = "EXPLAIN (FORMAT JSON, COSTS off) SELECT * FROM calls";
    assert_eq!(runs(plan, &s), "EXPLAIN SELECT * FROM calls");
}

#[test]
fn rejects_all_ddl_dml_and_multi_statement_injections() {
    for sql in [
        "INSERT INTO users VALUES (1)",
        "UPDATE users SET a = 1",
        "DELETE FROM users",
        "CREATE TABLE evil (id int)",
        "DROP TABLE users",
        "ALTER TABLE users ADD COLUMN x int",
        "TRUNCATE users",
        "COPY users TO '/tmp/out'",
        "GRANT ALL ON users TO public",
        "REVOKE SELECT ON users FROM public",
        "SET work_mem = '1GB'",
        "VACUUM users",
        "/* leading comment */ DROP TABLE users",
        "WITH d AS (DELETE FROM users RETURNING *) SELECT * FROM d",
        "SELECT * INTO new_tbl FROM users",
        "EXPLAIN INSERT INTO users VALUES (1)",
        "EXPLAIN DELETE FROM users",
        "EXPLAIN (ANALYZE) SELECT 1",
        "SELECT 1; DROP TABLE users",
        "SELECT 1; SELECT 2",
    ] {
        refused(sql, &session(), SQLSTATE_READ_ONLY);
    }
}

#[test]
fn tells_typos_from_writes() {
    for sql in [
        "SELECT 1 FROM",
        "WITH a AS (SELECT 1",
        "EXPLAIN SELECT )",
        "SELECT 'open",
        "SELECT \"open",
        "SELECT $$open",
        "SELECT 1 /* open",
        "EXPLAIN (FORMAT JSON",
    ] {
        refused(sql, &session(), SQLSTATE_SYNTAX_ERROR);
    }
}

#[test]
fn enforces_scoped_table_and_pinned_commit_boundaries() {
    let s = scoped_session(&["file.tlane:public_items"], Some(PIN));
    for sql in [
        "SELECT id, EXTRACT(YEAR FROM created_at) FROM \"file.tlane:public_items\"",
        "WITH top AS (SELECT * FROM \"file.tlane:public_items\" LIMIT 5) SELECT * FROM top",
    ] {
        assert_eq!(runs(sql, &s), sql);
    }

    for sql in [
        "SELECT * FROM \"file.tlane:secrets\"",
        "SELECT * FROM jobs",
        "SELECT * FROM \"file.tlane:public_items\" a, \"file.tlane:secrets\" b",
        "SELECT * FROM \"file.tlane:public_items\" JOIN \"file.tlane:secrets\" ON true",
        "SELECT * FROM \"file.tlane:public_items\" WHERE id IN (SELECT id FROM \"file.tlane:secrets\")",
        "WITH leak AS (SELECT * FROM \"file.tlane:secrets\") SELECT * FROM leak",
        "SELECT * FROM \"exp/v2\".\"file.tlane:public_items\"",
        "SELECT * FROM \"file.tlane:public_items\" FOR VERSION AS OF 'exp/v2'",
    ] {
        refused(sql, &s, SQLSTATE_INSUFFICIENT_PRIVILEGE);
    }
}

#[test]
fn a_pinned_session_names_its_version_by_branch_or_commit() {
    let s = scoped_session(&["file.tlane:public_items"], Some(PIN));
    let commit = format!("SELECT * FROM \"{PIN}\".\"file.tlane:public_items\"");
    // Aliases, text and comments that look like a table stay as they are.
    for sql in [
        commit.as_str(),
        "SELECT main.id FROM \"main\".\"file.tlane:public_items\" AS main",
        "SELECT '\"main\".\"x\"' FROM main . \"file.tlane:public_items\" -- main.x",
    ] {
        assert_eq!(runs(sql, &s), sql);
    }
    let other = commit.replace("0011", "1100");
    refused(&other, &s, SQLSTATE_INSUFFICIENT_PRIVILEGE);
}

#[test]
fn a_pinned_session_reads_nothing_about_the_live_store() {
    let everything = GatewaySession { pinned_commit: Some(PIN.into()), ..session() };
    runs("WITH jobs AS (SELECT * FROM \"a.tlane:x\") SELECT * FROM jobs", &everything);
    for table in [
        "jobs", "calls", "errors", "logs", "commits", "branches", "tags", "tables", "columns", "runs",
        "pins", "shares", "peers", "ops", "edges", "nodes", "versions", "refs", "workers", "projects",
    ] {
        // Not even if the token names it.
        for s in [&everything, &scoped_session(&[table], Some(PIN))] {
            for sql in [
                format!("SELECT * FROM {table}"),
                format!("SELECT * FROM \"main\".\"{table}\""),
                format!("SELECT * FROM \"{PIN}\".\"{table}\""),
                format!("SELECT * FROM \"a.tlane:x\" WHERE EXISTS (SELECT 1 FROM {table})"),
            ] {
                refused(&sql, s, SQLSTATE_INSUFFICIENT_PRIVILEGE);
            }
        }
    }
}

#[test]
fn rejects_all_nine_verifier1_sql_scope_bypasses() {
    let bypasses = [
        r#"SELECT * FROM (SELECT 1 AS x) a, "file.tlane:secret""#,
        r#"SELECT * FROM "file.tlane:public" a JOIN "file.tlane:public" b ON true, "file.tlane:secret""#,
        r#"WITH "file.tlane:secret" AS (SELECT * FROM "file.tlane:secret") SELECT * FROM "file.tlane:secret""#,
        r#"WITH leak AS (SELECT * FROM "file.tlane:secret"), "file.tlane:secret" AS (SELECT 1) SELECT * FROM leak"#,
        r#"SELECT * FROM (WITH "file.tlane:secret" AS (SELECT * FROM "file.tlane:secret") SELECT * FROM "file.tlane:secret") t"#,
        r#"SELECT $$'$$, * FROM "file.tlane:secret" -- '"#,
        r#"SELECT * FROM generate_series(1, (SELECT count(*) FROM "file.tlane:secret"))"#,
        r#"SELECT * FROM "file.tlane:public" FOR VERSION AS OF 'main', "file.tlane:secret""#,
        r#"SELECT * FROM ("file.tlane:public" a JOIN "file.tlane:public" b ON true), "file.tlane:secret""#,
    ];
    for pinned in [None, Some(PIN)] {
        let s = scoped_session(&["file.tlane:public"], pinned);
        for sql in bypasses {
            refused(sql, &s, SQLSTATE_INSUFFICIENT_PRIVILEGE);
        }
    }

    // A pinned token may not even name its own branch as a version.
    let pinned = scoped_session(&["file.tlane:public"], Some(PIN));
    refused(
        r#"SELECT * FROM "file.tlane:public" FOR VERSION AS OF 'main'"#,
        &pinned,
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
    );
}
