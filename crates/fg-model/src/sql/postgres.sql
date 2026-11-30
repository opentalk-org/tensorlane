CREATE TABLE IF NOT EXISTS tables (
    id BIGINT NOT NULL,
    name TEXT NOT NULL,
    kind TEXT NOT NULL,
    defined BIGINT NOT NULL,
    PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS heads (
    table_id BIGINT NOT NULL,
    version BIGINT NOT NULL,
    PRIMARY KEY (table_id)
);

CREATE TABLE IF NOT EXISTS versions (
    table_id BIGINT NOT NULL,
    version BIGINT NOT NULL,
    job TEXT,
    committed BIGINT NOT NULL,
    rows BIGINT NOT NULL,
    PRIMARY KEY (table_id, version)
);

CREATE TABLE IF NOT EXISTS recipes (
    table_id BIGINT NOT NULL,
    column_name TEXT NOT NULL,
    op_key TEXT NOT NULL,
    job TEXT,
    defined BIGINT NOT NULL,
    args TEXT NOT NULL,
    PRIMARY KEY (table_id, column_name, op_key)
);

CREATE TABLE IF NOT EXISTS jobs (
    id TEXT NOT NULL,
    name TEXT,
    status TEXT NOT NULL,
    submitted BIGINT NOT NULL,
    started BIGINT,
    finished BIGINT,
    git_commit TEXT,
    git_dirty_hash TEXT,
    bundle TEXT,
    client_host TEXT,
    pinned BOOLEAN NOT NULL,
    PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS files (
    table_id BIGINT NOT NULL,
    id BIGINT NOT NULL,
    fragment BIGINT NOT NULL,
    column_name TEXT,
    op_key TEXT,
    value_type TEXT,
    version BIGINT NOT NULL,
    rows BIGINT NOT NULL,
    tail_start BIGINT NOT NULL,
    tail_end BIGINT NOT NULL,
    PRIMARY KEY (table_id, id)
);

CREATE TABLE IF NOT EXISTS coverage (
    table_id BIGINT NOT NULL,
    fragment BIGINT NOT NULL,
    column_name TEXT NOT NULL,
    op_key TEXT NOT NULL,
    files_read TEXT NOT NULL,
    sample TEXT,
    PRIMARY KEY (table_id, fragment, column_name)
);

CREATE TABLE IF NOT EXISTS counters (
    name TEXT NOT NULL,
    next BIGINT NOT NULL,
    PRIMARY KEY (name)
);
