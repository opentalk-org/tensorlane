//! Unit & security tests for the read-only SQL guard and table-scope enforcer.

use tl_core::Set;
use tl_gateway::{
    GatewaySession, Quotas, SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_READ_ONLY, SqlAction, analyze_sql,
    parse_database_target,
};

fn full_session() -> GatewaySession {
    GatewaySession {
        principal: "tester".into(),
        project: "demo".into(),
        branch: "main".into(),
        pinned_commit: None,
        allowed_tables: None,
        scope: tl_run::Scope::everything(),
        quotas: Quotas::default(),
    }
}

fn scoped_session(tables: &[&str], pinned: Option<&str>) -> GatewaySession {
    GatewaySession {
        principal: "share".into(),
        project: "demo".into(),
        branch: "main".into(),
        pinned_commit: pinned.map(str::to_owned),
        allowed_tables: Some(tables.iter().map(|s| (*s).to_owned()).collect::<Set<_>>()),
        scope: tl_run::Scope::everything(),
        quotas: Quotas::default(),
    }
}

#[test]
fn parses_database_targets() {
    assert_eq!(parse_database_target("proj").unwrap(), ("proj".into(), "main".into()));
    assert_eq!(parse_database_target("proj@exp/v2").unwrap(), ("proj".into(), "exp/v2".into()));
    assert!(parse_database_target("").is_err());
    assert!(parse_database_target("proj@failed/run1").is_err());
    assert!(parse_database_target("proj@../escape").is_err());
}

#[test]
fn allows_read_only_queries_and_probes() {
    let s = full_session();
    assert_eq!(analyze_sql("   -- just a comment\n /* block */ ; ", &s).unwrap(), SqlAction::Empty);
    assert_eq!(
        analyze_sql("SHOW server_version", &s).unwrap(),
        SqlAction::Probe { column: "server_version", value: "16.0 (Tensorlane)".into() }
    );
    assert_eq!(
        analyze_sql("SHOW transaction_isolation;", &s).unwrap(),
        SqlAction::Probe { column: "transaction_isolation", value: "repeatable read".into() }
    );
    assert!(matches!(
        analyze_sql("SELECT version()", &s).unwrap(),
        SqlAction::Probe { column: "version", .. }
    ));
    assert_eq!(
        analyze_sql("SELECT current_schema()", &s).unwrap(),
        SqlAction::Probe { column: "current_schema", value: "public".into() }
    );
    assert_eq!(
        analyze_sql("SELECT current_database()", &s).unwrap(),
        SqlAction::Probe { column: "current_database", value: "demo@main".into() }
    );

    // Valid SELECT, WITH ... SELECT, EXPLAIN SELECT, and string literals with keywords/semicolons
    assert_eq!(analyze_sql("SELECT 1, '; DROP TABLE x;' AS msg;", &s).unwrap(), SqlAction::Query);
    assert_eq!(analyze_sql("SELECT $$DELETE FROM t;$$", &s).unwrap(), SqlAction::Query);
    assert_eq!(
        analyze_sql("WITH a AS (SELECT id FROM \"pipeline.tlane:items\") SELECT * FROM a", &s).unwrap(),
        SqlAction::Query
    );
    assert_eq!(analyze_sql("EXPLAIN SELECT * FROM jobs", &s).unwrap(), SqlAction::Query);
    assert_eq!(analyze_sql("EXPLAIN (FORMAT JSON) SELECT * FROM calls", &s).unwrap(), SqlAction::Query);
}

#[test]
fn rejects_all_ddl_dml_and_multi_statement_injections() {
    let s = full_session();
    let forbidden = [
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
        "SELECT 1; DROP TABLE users",
        "SELECT 1; SELECT 2",
    ];
    for sql in forbidden {
        let err = analyze_sql(sql, &s).expect_err(&format!("expected rejection for: {sql}"));
        assert_eq!(err.sqlstate, SQLSTATE_READ_ONLY, "wrong sqlstate for {sql}: {:?}", err);
    }
}

#[test]
fn enforces_scoped_table_and_pinned_commit_boundaries() {
    let s = scoped_session(&["file.tlane:public_items"], Some("abc123"));

    // Allowed: direct table, qualified with session branch, CTE over allowed table, EXTRACT(... FROM col)
    assert_eq!(
        analyze_sql("SELECT id, EXTRACT(YEAR FROM created_at) FROM \"file.tlane:public_items\"", &s).unwrap(),
        SqlAction::Query
    );
    assert_eq!(
        analyze_sql("SELECT * FROM \"main\".\"file.tlane:public_items\"", &s).unwrap(),
        SqlAction::Query
    );
    assert_eq!(
        analyze_sql("WITH top AS (SELECT * FROM \"file.tlane:public_items\" LIMIT 5) SELECT * FROM top", &s)
            .unwrap(),
        SqlAction::Query
    );

    // Rejected: ungranted table, comma-join bypass, subquery bypass, CTE bypass, cross-branch, FOR VERSION AS OF
    let denied = [
        "SELECT * FROM \"file.tlane:secrets\"",
        "SELECT * FROM jobs",
        "SELECT * FROM \"file.tlane:public_items\" a, \"file.tlane:secrets\" b",
        "SELECT * FROM \"file.tlane:public_items\" JOIN \"file.tlane:secrets\" ON true",
        "SELECT * FROM \"file.tlane:public_items\" WHERE id IN (SELECT id FROM \"file.tlane:secrets\")",
        "WITH leak AS (SELECT * FROM \"file.tlane:secrets\") SELECT * FROM leak",
        "SELECT * FROM \"exp/v2\".\"file.tlane:public_items\"",
        "SELECT * FROM \"file.tlane:public_items\" FOR VERSION AS OF 'exp/v2'",
    ];
    for sql in denied {
        let err = analyze_sql(sql, &s).expect_err(&format!("expected scope denial for: {sql}"));
        assert_eq!(err.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE, "wrong sqlstate for {sql}: {:?}", err);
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

    for pinned in [None, Some("commit-pin-1")] {
        let s = scoped_session(&["file.tlane:public"], pinned);
        for sql in bypasses {
            let err = analyze_sql(sql, &s).expect_err(&format!("expected bypass rejection for: {sql}"));
            assert_eq!(
                err.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE,
                "wrong sqlstate for bypass `{sql}` (pinned={pinned:?}): {err:?}"
            );
        }
    }

    // Pinned commit must also reject FOR VERSION AS OF even when naming the session's own branch.
    let pinned_only = scoped_session(&["file.tlane:public"], Some("commit-pin-1"));
    let err = analyze_sql(r#"SELECT * FROM "file.tlane:public" FOR VERSION AS OF 'main'"#, &pinned_only)
        .expect_err("pinned token must reject FOR VERSION AS OF");
    assert_eq!(err.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE);
}
