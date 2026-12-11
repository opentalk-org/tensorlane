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
    project_id BIGINT NOT NULL DEFAULT 1,
    ir TEXT,
    targets TEXT NOT NULL DEFAULT '[]',
    inputs TEXT NOT NULL DEFAULT '[]',
    options TEXT NOT NULL DEFAULT '{}',
    workers TEXT NOT NULL DEFAULT '[]',
    error TEXT,
    progress TEXT,
    tlane TEXT,
    trun TEXT,
    tvar TEXT,
    description TEXT,
    PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS counters (
    name TEXT NOT NULL,
    next BIGINT NOT NULL,
    PRIMARY KEY (name)
);

CREATE TABLE IF NOT EXISTS projects (
    id BIGINT NOT NULL,
    org TEXT NOT NULL,
    name TEXT NOT NULL,
    store TEXT NOT NULL,
    created BIGINT NOT NULL,
    opened BIGINT,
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
    defined BIGINT NOT NULL,
    PRIMARY KEY (op_key, name)
);

CREATE TABLE IF NOT EXISTS chains (
    call_key TEXT NOT NULL,
    owner_edge TEXT NOT NULL,
    op_key TEXT NOT NULL,
    block BIGINT NOT NULL,
    kind TEXT NOT NULL,
    status TEXT NOT NULL,
    links BIGINT NOT NULL,
    job TEXT NOT NULL,
    seed BIGINT NOT NULL,
    PRIMARY KEY (call_key)
);

CREATE TABLE IF NOT EXISTS links (
    call_key TEXT NOT NULL,
    k BIGINT NOT NULL,
    key TEXT NOT NULL,
    prev_state TEXT NOT NULL,
    state TEXT,
    state_at TEXT,
    input_digest TEXT NOT NULL,
    read_version BIGINT NOT NULL,
    read_end TEXT NOT NULL,
    reads TEXT NOT NULL,
    rows TEXT NOT NULL,
    job TEXT NOT NULL,
    committed BIGINT NOT NULL,
    PRIMARY KEY (call_key, k)
);

CREATE TABLE IF NOT EXISTS "values" (
    edge_hash TEXT NOT NULL,
    op_key TEXT NOT NULL,
    call_key TEXT NOT NULL,
    blob TEXT,
    inline BYTEA,
    job TEXT NOT NULL,
    committed BIGINT NOT NULL,
    PRIMARY KEY (edge_hash),
    CHECK ((blob IS NULL) <> (inline IS NULL))
);

CREATE TABLE IF NOT EXISTS packs (
    id BIGINT NOT NULL,
    owner_ref TEXT,
    size BIGINT NOT NULL,
    tail_start BIGINT NOT NULL,
    tail_end BIGINT NOT NULL,
    version BIGINT NOT NULL,
    PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS lsm_runs (
    map TEXT NOT NULL,
    id BIGINT NOT NULL,
    tier BIGINT NOT NULL,
    keys BIGINT NOT NULL,
    tail_start BIGINT NOT NULL,
    tail_end BIGINT NOT NULL,
    retired BIGINT,
    PRIMARY KEY (map, id)
);

CREATE TABLE IF NOT EXISTS nodes (
    id TEXT NOT NULL,
    host TEXT NOT NULL,
    labels TEXT NOT NULL,
    cpu DOUBLE PRECISION NOT NULL,
    gpu DOUBLE PRECISION NOT NULL,
    memory TEXT NOT NULL,
    budget TEXT NOT NULL,
    version TEXT NOT NULL,
    token TEXT NOT NULL,
    started BIGINT NOT NULL,
    seen BIGINT NOT NULL,
    alive BOOLEAN NOT NULL,
    PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS workers (
    node_id TEXT NOT NULL,
    process BIGINT NOT NULL,
    name TEXT NOT NULL,
    env TEXT,
    cpu DOUBLE PRECISION NOT NULL,
    gpu DOUBLE PRECISION NOT NULL,
    memory TEXT NOT NULL,
    ops TEXT NOT NULL,
    transport TEXT NOT NULL,
    started BIGINT NOT NULL,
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
    created BIGINT NOT NULL,
    revoked BIGINT,
    PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS secrets (
    org TEXT NOT NULL,
    name TEXT NOT NULL,
    sealed BYTEA NOT NULL,
    version BIGINT NOT NULL,
    created BIGINT NOT NULL,
    PRIMARY KEY (org, name)
);

CREATE TABLE IF NOT EXISTS stores (
    org TEXT NOT NULL,
    target TEXT NOT NULL,
    endpoint TEXT,
    region TEXT,
    access_key TEXT,
    secret_sealed BYTEA,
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
    rows_in BIGINT NOT NULL,
    queued BIGINT NOT NULL,
    read BIGINT NOT NULL,
    starved_s DOUBLE PRECISION NOT NULL,
    saturated_s DOUBLE PRECISION NOT NULL,
    blocked_s DOUBLE PRECISION NOT NULL,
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
