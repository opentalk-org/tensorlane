CREATE TABLE IF NOT EXISTS tables (
    id INTEGER NOT NULL,
    name TEXT NOT NULL,
    kind TEXT NOT NULL,
    defined INTEGER NOT NULL,
    PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS heads (
    table_id INTEGER NOT NULL,
    version INTEGER NOT NULL,
    PRIMARY KEY (table_id)
);

CREATE TABLE IF NOT EXISTS versions (
    table_id INTEGER NOT NULL,
    version INTEGER NOT NULL,
    job TEXT,
    committed INTEGER NOT NULL,
    rows INTEGER NOT NULL,
    PRIMARY KEY (table_id, version)
);

CREATE TABLE IF NOT EXISTS recipes (
    table_id INTEGER NOT NULL,
    column_name TEXT NOT NULL,
    op_key TEXT NOT NULL,
    job TEXT,
    defined INTEGER NOT NULL,
    args TEXT NOT NULL,
    PRIMARY KEY (table_id, column_name, op_key)
);

CREATE TABLE IF NOT EXISTS jobs (
    id TEXT NOT NULL,
    name TEXT,
    status TEXT NOT NULL,
    submitted INTEGER NOT NULL,
    started INTEGER,
    finished INTEGER,
    git_commit TEXT,
    git_dirty_hash TEXT,
    bundle TEXT,
    client_host TEXT,
    pinned BOOLEAN NOT NULL,
    PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS files (
    table_id INTEGER NOT NULL,
    id INTEGER NOT NULL,
    fragment INTEGER NOT NULL,
    column_name TEXT,
    op_key TEXT,
    value_type TEXT,
    version INTEGER NOT NULL,
    rows INTEGER NOT NULL,
    tail_start INTEGER NOT NULL,
    tail_end INTEGER NOT NULL,
    PRIMARY KEY (table_id, id)
);

CREATE TABLE IF NOT EXISTS coverage (
    table_id INTEGER NOT NULL,
    fragment INTEGER NOT NULL,
    column_name TEXT NOT NULL,
    op_key TEXT NOT NULL,
    files_read TEXT NOT NULL,
    sample TEXT,
    PRIMARY KEY (table_id, fragment, column_name)
);

CREATE TABLE IF NOT EXISTS counters (
    name TEXT NOT NULL,
    next INTEGER NOT NULL,
    PRIMARY KEY (name)
);
