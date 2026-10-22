/// One statement per entry; every statement is valid in both SQLite and Postgres.
pub(crate) const MIGRATIONS: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS counters (project TEXT NOT NULL, name TEXT NOT NULL, value BIGINT NOT NULL, PRIMARY KEY (project, name))",
    "CREATE TABLE IF NOT EXISTS projects (name TEXT PRIMARY KEY, store TEXT NOT NULL, created BIGINT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS tables (project TEXT NOT NULL, name TEXT NOT NULL, kind TEXT NOT NULL, next_pos BIGINT NOT NULL, created BIGINT NOT NULL, PRIMARY KEY (project, name))",
    "CREATE TABLE IF NOT EXISTS table_versions (project TEXT NOT NULL, tbl TEXT NOT NULL, seq BIGINT NOT NULL, lance_version BIGINT NOT NULL, job TEXT, rows BIGINT NOT NULL, time BIGINT NOT NULL, columns TEXT, PRIMARY KEY (project, seq))",
    "CREATE TABLE IF NOT EXISTS recipes (project TEXT NOT NULL, table_name TEXT NOT NULL, column_name TEXT NOT NULL, op_key TEXT NOT NULL, version TEXT NOT NULL, job TEXT, defined BIGINT NOT NULL, PRIMARY KEY (project, table_name, column_name, version))",
    "CREATE TABLE IF NOT EXISTS ops (project TEXT NOT NULL, name TEXT NOT NULL, op_key TEXT NOT NULL, code_hash TEXT NOT NULL, packages TEXT NOT NULL, reaches TEXT NOT NULL, init TEXT NOT NULL, args TEXT NOT NULL, defined_in_job TEXT, doc TEXT, defined BIGINT NOT NULL, PRIMARY KEY (project, name, op_key))",
    "CREATE TABLE IF NOT EXISTS jobs (project TEXT NOT NULL, id TEXT NOT NULL, name TEXT, status TEXT NOT NULL, submitted BIGINT NOT NULL, started BIGINT, finished BIGINT, git_commit TEXT, git_dirty_hash TEXT, client_host TEXT, targets TEXT NOT NULL, pinned BIGINT NOT NULL, inputs TEXT NOT NULL, error TEXT, PRIMARY KEY (project, id))",
    "CREATE TABLE IF NOT EXISTS calls (project TEXT NOT NULL, id TEXT NOT NULL, job TEXT NOT NULL, op TEXT NOT NULL, call_key TEXT NOT NULL, tbl TEXT, status TEXT NOT NULL, rows_out BIGINT NOT NULL, result_blob TEXT, cursor TEXT, started BIGINT NOT NULL, finished BIGINT, base TEXT, PRIMARY KEY (project, id))",
    "CREATE INDEX IF NOT EXISTS calls_by_key ON calls (project, call_key)",
    "CREATE INDEX IF NOT EXISTS calls_by_base ON calls (project, base)",
    "CREATE TABLE IF NOT EXISTS workers (project TEXT NOT NULL, name TEXT NOT NULL, process TEXT NOT NULL, host TEXT NOT NULL, env TEXT, cpu DOUBLE PRECISION NOT NULL, gpu DOUBLE PRECISION NOT NULL, memory TEXT NOT NULL, ops TEXT NOT NULL, transport TEXT NOT NULL, started BIGINT NOT NULL, alive BIGINT NOT NULL, PRIMARY KEY (project, name, process))",
    "CREATE TABLE IF NOT EXISTS secrets (project TEXT NOT NULL, name TEXT NOT NULL, value TEXT NOT NULL, PRIMARY KEY (project, name))",
    "CREATE TABLE IF NOT EXISTS views (project TEXT NOT NULL, name TEXT NOT NULL, sql TEXT NOT NULL, params TEXT NOT NULL, stored BIGINT NOT NULL, PRIMARY KEY (project, name))",
    "CREATE TABLE IF NOT EXISTS logs (project TEXT NOT NULL, path TEXT NOT NULL, node TEXT NOT NULL, applied BIGINT NOT NULL, rejected BIGINT NOT NULL, time BIGINT NOT NULL, PRIMARY KEY (project, path))",
    "CREATE TABLE IF NOT EXISTS leases (project TEXT NOT NULL, job TEXT NOT NULL, generation BIGINT NOT NULL, lo BIGINT NOT NULL, hi BIGINT NOT NULL, node TEXT NOT NULL, status TEXT NOT NULL, started BIGINT NOT NULL, finished BIGINT, PRIMARY KEY (project, generation))",
    "CREATE TABLE IF NOT EXISTS collected (project TEXT NOT NULL, job TEXT NOT NULL, time BIGINT NOT NULL, PRIMARY KEY (project, job))",
];
