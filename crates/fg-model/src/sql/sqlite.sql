CREATE TABLE IF NOT EXISTS tables (
    id INTEGER NOT NULL,
    name TEXT NOT NULL,
    kind TEXT NOT NULL,
    defined INTEGER NOT NULL,
    project_id INTEGER NOT NULL DEFAULT 1,
    store TEXT,
    doc TEXT,
    index_cols TEXT NOT NULL DEFAULT '[]',
    disk_cache BOOLEAN NOT NULL DEFAULT FALSE,
    owner TEXT,
    definition TEXT,
    dropped INTEGER,
    literal TEXT,
    PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS heads (
    table_id INTEGER NOT NULL,
    version INTEGER NOT NULL,
    lance INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (table_id)
);

CREATE TABLE IF NOT EXISTS versions (
    table_id INTEGER NOT NULL,
    version INTEGER NOT NULL,
    job TEXT,
    committed INTEGER NOT NULL,
    rows INTEGER NOT NULL,
    lance INTEGER NOT NULL DEFAULT 0,
    kind TEXT NOT NULL DEFAULT 'job',
    round INTEGER,
    PRIMARY KEY (table_id, version)
);

CREATE TABLE IF NOT EXISTS recipes (
    table_id INTEGER NOT NULL,
    column_name TEXT NOT NULL,
    op_key TEXT NOT NULL,
    job TEXT,
    defined INTEGER NOT NULL,
    args TEXT NOT NULL,
    recipe TEXT NOT NULL DEFAULT '',
    removed INTEGER,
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
    project_id INTEGER NOT NULL DEFAULT 1,
    ir TEXT,
    targets TEXT NOT NULL DEFAULT '[]',
    inputs TEXT NOT NULL DEFAULT '[]',
    options TEXT NOT NULL DEFAULT '{}',
    workers TEXT NOT NULL DEFAULT '[]',
    error TEXT,
    progress TEXT,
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
    size INTEGER NOT NULL DEFAULT 0,
    retired INTEGER,
    extra TEXT NOT NULL DEFAULT '[]',
    span TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS coverage (
    table_id INTEGER NOT NULL,
    fragment INTEGER NOT NULL,
    column_name TEXT NOT NULL,
    op_key TEXT NOT NULL,
    files_read TEXT NOT NULL,
    sample TEXT,
    recipe TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (table_id, fragment, column_name)
);

CREATE TABLE IF NOT EXISTS counters (
    name TEXT NOT NULL,
    next INTEGER NOT NULL,
    PRIMARY KEY (name)
);

CREATE TABLE IF NOT EXISTS projects (
    id INTEGER NOT NULL,
    org TEXT NOT NULL,
    name TEXT NOT NULL,
    store TEXT NOT NULL,
    created INTEGER NOT NULL,
    opened INTEGER,
    UNIQUE (org, name),
    PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS ops (
    op_key TEXT NOT NULL,
    name TEXT NOT NULL,
    code_hash TEXT NOT NULL,
    packages TEXT,
    reaches TEXT,
    init TEXT,
    args TEXT,
    defined_in_job TEXT,
    doc TEXT,
    returns TEXT,
    defined INTEGER NOT NULL,
    PRIMARY KEY (op_key, name)
);

CREATE TABLE IF NOT EXISTS keeps (
    op_key TEXT NOT NULL,
    kept_key TEXT NOT NULL,
    defined INTEGER NOT NULL,
    PRIMARY KEY (op_key, kept_key)
);

CREATE TABLE IF NOT EXISTS writers (
    table_id INTEGER NOT NULL,
    name TEXT NOT NULL,
    rank INTEGER NOT NULL,
    source TEXT NOT NULL,
    column_name TEXT,
    defined INTEGER NOT NULL,
    dropped INTEGER,
    ir TEXT,
    bundle TEXT,
    UNIQUE (table_id, rank),
    PRIMARY KEY (table_id, name)
);

CREATE TABLE IF NOT EXISTS chains (
    call_key TEXT NOT NULL,
    table_id INTEGER NOT NULL,
    op_key TEXT NOT NULL,
    block INTEGER NOT NULL,
    kind TEXT NOT NULL,
    status TEXT NOT NULL,
    links INTEGER NOT NULL,
    job TEXT NOT NULL,
    seed INTEGER NOT NULL,
    PRIMARY KEY (call_key)
);

CREATE TABLE IF NOT EXISTS links (
    call_key TEXT NOT NULL,
    k INTEGER NOT NULL,
    key TEXT NOT NULL,
    prev_state TEXT NOT NULL,
    state TEXT,
    state_at TEXT,
    input_digest TEXT NOT NULL,
    read_version INTEGER NOT NULL,
    read_end TEXT NOT NULL,
    reads TEXT NOT NULL,
    rows TEXT NOT NULL,
    job TEXT NOT NULL,
    committed INTEGER NOT NULL,
    PRIMARY KEY (call_key, k)
);

CREATE TABLE IF NOT EXISTS "values" (
    project_id INTEGER NOT NULL,
    name TEXT NOT NULL,
    op_key TEXT NOT NULL,
    call_key TEXT NOT NULL,
    blob TEXT,
    inline BLOB,
    job TEXT NOT NULL,
    committed INTEGER NOT NULL,
    PRIMARY KEY (project_id, name),
    CHECK ((blob IS NULL) <> (inline IS NULL))
);

CREATE TABLE IF NOT EXISTS packs (
    id INTEGER NOT NULL,
    table_id INTEGER,
    size INTEGER NOT NULL,
    tail_start INTEGER NOT NULL,
    tail_end INTEGER NOT NULL,
    version INTEGER NOT NULL,
    PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS lsm_runs (
    map TEXT NOT NULL,
    id INTEGER NOT NULL,
    tier INTEGER NOT NULL,
    keys INTEGER NOT NULL,
    tail_start INTEGER NOT NULL,
    tail_end INTEGER NOT NULL,
    retired INTEGER,
    PRIMARY KEY (map, id)
);

CREATE TABLE IF NOT EXISTS nodes (
    id TEXT NOT NULL,
    host TEXT NOT NULL,
    labels TEXT NOT NULL,
    cpu REAL NOT NULL,
    gpu REAL NOT NULL,
    memory TEXT NOT NULL,
    budget TEXT NOT NULL,
    version TEXT NOT NULL,
    token TEXT NOT NULL,
    started INTEGER NOT NULL,
    seen INTEGER NOT NULL,
    alive BOOLEAN NOT NULL,
    PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS workers (
    node_id TEXT NOT NULL,
    process INTEGER NOT NULL,
    name TEXT NOT NULL,
    env TEXT,
    cpu REAL NOT NULL,
    gpu REAL NOT NULL,
    memory TEXT NOT NULL,
    ops TEXT NOT NULL,
    transport TEXT NOT NULL,
    started INTEGER NOT NULL,
    alive BOOLEAN NOT NULL,
    status TEXT NOT NULL,
    reason TEXT,
    PRIMARY KEY (node_id, process)
);

CREATE TABLE IF NOT EXISTS tokens (
    id TEXT NOT NULL,
    kind TEXT NOT NULL,
    org TEXT,
    hosts TEXT NOT NULL,
    policy TEXT,
    secret_hash TEXT NOT NULL,
    created INTEGER NOT NULL,
    revoked INTEGER,
    PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS secrets (
    org TEXT NOT NULL,
    name TEXT NOT NULL,
    sealed BLOB NOT NULL,
    version INTEGER NOT NULL,
    created INTEGER NOT NULL,
    PRIMARY KEY (org, name)
);

CREATE TABLE IF NOT EXISTS stores (
    org TEXT NOT NULL,
    target TEXT NOT NULL,
    endpoint TEXT,
    region TEXT,
    access_key TEXT,
    secret_sealed BLOB,
    allow_http BOOLEAN NOT NULL,
    is_default BOOLEAN NOT NULL,
    PRIMARY KEY (org, target)
);

CREATE TABLE IF NOT EXISTS edges (
    job TEXT NOT NULL,
    upstream TEXT NOT NULL,
    downstream TEXT NOT NULL,
    op TEXT,
    label TEXT NOT NULL,
    rows_in INTEGER NOT NULL,
    queued INTEGER NOT NULL,
    read INTEGER NOT NULL,
    starved_s REAL NOT NULL,
    saturated_s REAL NOT NULL,
    blocked_s REAL NOT NULL,
    PRIMARY KEY (job, upstream, downstream)
);

CREATE TABLE IF NOT EXISTS meta (
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    PRIMARY KEY (key)
);

CREATE TABLE IF NOT EXISTS tags (
    tag TEXT NOT NULL,
    job_id TEXT NOT NULL,
    PRIMARY KEY (tag)
);

CREATE INDEX IF NOT EXISTS links_read_end ON links (call_key, read_end);
CREATE INDEX IF NOT EXISTS files_table_version ON files (table_id, version, retired);
CREATE INDEX IF NOT EXISTS files_table_retired ON files (table_id, retired, version);
CREATE INDEX IF NOT EXISTS files_computed ON files (table_id, version, column_name) WHERE column_name IS NOT NULL;
CREATE INDEX IF NOT EXISTS files_ext ON files (table_id) WHERE retired IS NULL AND instr(extra, 'ext_parquet') > 0;
CREATE INDEX IF NOT EXISTS files_op_key ON files (op_key) WHERE retired IS NULL;
CREATE INDEX IF NOT EXISTS files_table_fragment ON files (table_id, fragment, version);
