//! What the read-only guard lets through, and what tokens may name.
use tl_api::{Parameters, Scalar};
use tl_core::Set;
use tl_run::Scope;

use super::guard::{SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_READ_ONLY, SQLSTATE_SYNTAX_ERROR};
use super::{Setup, SqlAction, SqlGuardError, casts, guard, statements, without_rows};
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

/// Check a statement that has no parameters.
fn analyze(sql: &str, session: &GatewaySession) -> Result<SqlAction, SqlGuardError> {
    guard::analyze(sql, &Parameters::default(), session)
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
        ("SHOW transaction_isolation;", "transaction_isolation", "read committed"),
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
        "SET work_mem = (SELECT 1)",
        "SET ROLE postgres",
        "SET SESSION AUTHORIZATION postgres",
        "BEGIN READ WRITE",
        "BEGIN; DROP TABLE users",
        "ROLLBACK TO SAVEPOINT a",
        "COMMIT PREPARED 'a'",
        "SAVEPOINT a",
        "DISCARD PLANS",
        "PREPARE a AS SELECT 1",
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

#[test]
fn parameters_are_numbered_and_never_read_as_sql() {
    let found = casts("SELECT $2::Int8, '$9', \"$8\" -- $7\n WHERE x = $1 AND y$6 = $$ $5 $$").unwrap();
    assert_eq!(found, [None, Some("Int8")]);
    assert!(casts("SELECT 1").unwrap().is_empty());
    let times =
        "SELECT $1::timestamp with time zone, $2::TIMESTAMP(3) WITH TIME ZONE, $3::timestamp, $4::date";
    assert_eq!(casts(times).unwrap(), ["timestamptz", "timestamptz", "timestamp", "date"].map(Some));
    for bad in ["SELECT $0", "SELECT $65536", "SELECT $99999999999999999999999"] {
        assert_eq!(casts(bad).unwrap_err().sqlstate, "42P02", "{bad}");
    }

    let s = scoped_session(&["a.tlane:t"], None);
    let bound = |sql: &str, values: &[&str]| {
        let positional = values.iter().map(|value| Scalar::from(*value)).collect();
        guard::analyze(sql, &Parameters { positional, ..Default::default() }, &s)
    };
    let sql = "SELECT * FROM \"a.tlane:t\" WHERE x = $1";
    let hostile = "'; DROP TABLE x; SELECT * FROM \"b.tlane:t\" --";
    assert_eq!(bound(sql, &[hostile]).unwrap(), SqlAction::Query { statement: sql.into() });
    for (sql, values) in [(sql, &[][..]), (sql, &["a", "b"]), ("SELECT ?", &[]), ("SELECT $2", &["a", "b"])] {
        assert_eq!(bound(sql, values).unwrap_err().sqlstate, "42P02", "{sql} {values:?}");
    }
    // A parameter cannot name a table.
    assert!(bound("SELECT * FROM $1", &["b.tlane:t"]).is_err());
}

#[test]
fn a_statement_without_its_rows_is_still_one_query() {
    let s = session();
    for sql in [
        "SELECT x FROM \"a.tlane:t\" ORDER BY x LIMIT 5; -- all",
        "WITH a AS (SELECT 1 AS x) SELECT x AS y, x AS y FROM a -- end",
        "(SELECT 1) UNION ALL SELECT 2",
    ] {
        let empty = without_rows(sql).unwrap();
        assert!(empty.ends_with("LIMIT 0"), "{empty}");
        runs(&empty, &s);
    }
    assert_eq!(without_rows("EXPLAIN SELECT 1").unwrap(), "EXPLAIN SELECT 1");
}

#[test]
fn sessions_may_be_set_up_but_not_changed() {
    let s = scoped_session(&[], Some(PIN));
    for (sql, setup) in [
        ("BEGIN", Setup::Begin),
        ("begin transaction isolation level read committed read only;", Setup::Begin),
        ("BEGIN READ ONLY", Setup::Begin),
        ("BEGIN ISOLATION LEVEL READ UNCOMMITTED, READ ONLY, NOT DEFERRABLE", Setup::Begin),
        ("SET TRANSACTION ISOLATION LEVEL READ COMMITTED", Setup::Set),
        ("SET default_transaction_isolation = 'read committed'", Setup::Set),
        ("START TRANSACTION READ ONLY", Setup::Start),
        ("COMMIT /* all */", Setup::Commit),
        ("END TRANSACTION", Setup::Commit),
        ("ROLLBACK WORK", Setup::Rollback),
        ("ABORT", Setup::Rollback),
        ("SET work_mem = '1GB'", Setup::Set),
        ("SET LOCAL TimeZone = 'UTC'", Setup::Set),
        ("SET SESSION statement_timeout TO -1", Setup::Set),
        ("SET my.setting TO DEFAULT", Setup::Set),
        ("SET TIME ZONE 'Europe/Berlin'", Setup::Set),
        ("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY", Setup::Set),
        ("SET default_transaction_read_only = on", Setup::Set),
        ("SET NAMES 'UTF8'", Setup::Set),
        ("SET DateStyle = 'ISO, MDY'", Setup::Set),
        ("SET search_path TO \"$user\", public", Setup::Set),
        ("RESET ALL", Setup::Reset),
        ("DISCARD ALL", Setup::Discard),
    ] {
        assert_eq!(analyze(sql, &s).unwrap(), SqlAction::Session(setup), "{sql}");
    }
    for (sql, state) in [
        ("SET TRANSACTION READ WRITE", "25006"),
        ("SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE", "25006"),
        ("SET transaction_read_only = off", "25006"),
        ("SET \"default_transaction_read_only\" TO 'false'", "25006"),
        ("SET role = admin", "25006"),
        ("SET session_authorization TO 'admin'", "25006"),
        ("BEGIN ISOLATION LEVEL REPEATABLE READ", "0A000"),
        ("BEGIN READ ONLY, ISOLATION LEVEL SERIALIZABLE", "0A000"),
        ("START TRANSACTION ISOLATION LEVEL SERIALIZABLE", "0A000"),
        ("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY", "0A000"),
        ("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE", "0A000"),
        ("SET transaction_isolation = 'repeatable read'", "0A000"),
        ("SET default_transaction_isolation TO 'serializable'", "0A000"),
        ("SET client_encoding = 'LATIN1'", "0A000"),
        ("SET standard_conforming_strings = off", "0A000"),
        ("SET DateStyle = 'German'", "0A000"),
        ("SET search_path = other", "0A000"),
        ("SET bytea_output = escape", "0A000"),
        ("BEGIN READ ONLY,", "42601"),
        ("BEGIN ISOLATION LEVEL CHAOS", "42601"),
        ("SET a = b c", "25006"),
        ("SET a", "25006"),
    ] {
        refused(sql, &s, state);
    }
}

#[test]
fn semicolons_end_statements_only_outside_of_text() {
    let sql = ";; SET a = ';' ; -- one; two\n SELECT $$;$$, \";\" /* ; */ ; ";
    assert_eq!(statements(sql).unwrap(), ["SET a = ';'", "SELECT $$;$$, \";\""]);
    assert!(statements(" ; /* ; */ ;").unwrap().is_empty());
}
