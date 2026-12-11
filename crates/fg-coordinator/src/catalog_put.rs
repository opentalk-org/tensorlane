//! Generic SQLite upsert/bind helpers and `CatalogEdit` for `catalog::Catalog`.

use fg_model::fleet::{
    Chain, Edge, LinkRow, Node, Op, Pack, Project, Run, Secret, StoreRow, Token, ValueRow, Worker,
};
use fg_model::ids::{FileId, TableId};
use fg_model::record::{Coverage, File, Head, Job, Recipe, Table, TableKind, Version};
use fg_model::{Error, Result};
use sqlx::{Sqlite, SqliteConnection, query};
use std::collections::BTreeMap;

/// Transient in-memory wire-DTO cache for `fg-node` leases during an active coordinator session.
/// Never persisted to SQLite; durable ground truth lives strictly in pure VE tables (`sources`,
/// `supergroup_done`, `runs`, `group_stats`, `fn_keep`, `_commits/`).
#[derive(Clone, Default)]
pub struct SessionMem {
    pub(crate) tables: BTreeMap<TableId, Table>,
    pub(crate) hydrated_kind: std::collections::BTreeSet<TableId>,
    pub(crate) source_names: BTreeMap<TableId, String>,
    pub(crate) heads: BTreeMap<TableId, Head>,
    pub(crate) versions: BTreeMap<TableId, Vec<Version>>,
    pub(crate) files: BTreeMap<FileId, File>,
    pub(crate) recipes: Vec<Recipe>,
    pub(crate) coverage: Vec<Coverage>,
}

impl SessionMem {
    pub(crate) fn source_id(&self, t: TableId) -> String {
        self.tables
            .get(&t)
            .map(|r| r.name.clone())
            .or_else(|| self.source_names.get(&t).cloned())
            .unwrap_or_default()
    }
    pub(crate) fn put_table(&mut self, r: Table) {
        self.source_names.insert(r.id, r.name.clone());
        self.tables.insert(r.id, r);
    }
    pub(crate) fn resolve_table(&mut self, name: &str, kind: TableKind) -> Option<(TableId, TableKind)> {
        let t = self.tables.values_mut().find(|t| t.name == name && t.dropped.is_none())?;
        if self.hydrated_kind.remove(&t.id) {
            t.kind = kind;
        }
        Some((t.id, t.kind))
    }
    pub(crate) fn put_head(&mut self, r: Head) {
        self.heads.insert(r.table_id, r);
    }
    pub(crate) fn put_version(&mut self, r: Version) {
        let vs = self.versions.entry(r.table_id).or_default();
        if let Some(slot) = vs.iter_mut().find(|v| v.version == r.version) {
            *slot = r;
        } else {
            vs.push(r);
            vs.sort_by_key(|v| v.version);
        }
    }
    pub(crate) fn put_file(&mut self, r: File) {
        self.files.insert(r.id, r);
    }
    pub(crate) fn put_recipe(&mut self, r: Recipe) {
        if let Some(slot) = self
            .recipes
            .iter_mut()
            .find(|x| x.table_id == r.table_id && x.column_name == r.column_name && x.op_key == r.op_key)
        {
            *slot = r;
        } else {
            self.recipes.push(r);
        }
    }
    pub(crate) fn put_coverage(&mut self, r: Coverage) {
        if let Some(slot) = self
            .coverage
            .iter_mut()
            .find(|x| x.table_id == r.table_id && x.fragment == r.fragment && x.column_name == r.column_name)
        {
            *slot = r;
        } else {
            self.coverage.push(r);
        }
    }
    pub(crate) fn retire_file(&mut self, id: FileId, ver: u64) {
        if let Some(f) = self.files.get_mut(&id)
            && f.retired.is_none()
        {
            f.retired = Some(ver as i64);
        }
    }
}

pub(crate) const PROJECT: TableId = TableId(0);

#[derive(Clone, Debug)]
#[allow(clippy::large_enum_variant)]
pub(crate) enum CatalogEdit {
    Table(Table),
    Job(Job),
    Op(Op),
    Recipe(Recipe),
    Pack(Pack),
    Token(Token),
    Secret(Secret),
    Store(StoreRow),
    Edge(Edge),
}

pub(crate) fn failed(what: &str) -> impl Fn(sqlx::Error) -> Error + '_ {
    move |e| Error::Failed(format!("{what}: {e}"))
}

pub(crate) fn bind_json<'q>(
    q: sqlx::query::Query<'q, Sqlite, sqlx::sqlite::SqliteArguments>,
    v: &'q serde_json::Value,
) -> sqlx::query::Query<'q, Sqlite, sqlx::sqlite::SqliteArguments> {
    match v {
        serde_json::Value::Null => q.bind(None::<String>),
        serde_json::Value::Bool(b) => q.bind(*b),
        serde_json::Value::Number(n) => match n.as_i64() {
            Some(i) => q.bind(i),
            None => q.bind(n.as_f64().unwrap_or(0.0)),
        },
        serde_json::Value::String(s) => q.bind(s.as_str()),
        other => q.bind(other.to_string()),
    }
}

pub(crate) fn bind_json_as<'q, T>(
    q: sqlx::query::QueryAs<'q, Sqlite, T, sqlx::sqlite::SqliteArguments>,
    v: &'q serde_json::Value,
) -> sqlx::query::QueryAs<'q, Sqlite, T, sqlx::sqlite::SqliteArguments> {
    match v {
        serde_json::Value::Null => q.bind(None::<String>),
        serde_json::Value::Bool(b) => q.bind(*b),
        serde_json::Value::Number(n) => match n.as_i64() {
            Some(i) => q.bind(i),
            None => q.bind(n.as_f64().unwrap_or(0.0)),
        },
        serde_json::Value::String(s) => q.bind(s.as_str()),
        other => q.bind(other.to_string()),
    }
}

#[async_trait::async_trait]
pub trait PutRow: Sync {
    async fn put_tx(&self, tx: &mut SqliteConnection, mem: &mut SessionMem) -> Result<()>;
}

macro_rules! ex {
    ($tx:expr, $sql:expr $(, $v:expr)*) => {{
        let _: sqlx::sqlite::SqliteQueryResult =
            query($sql)$(.bind($v))*.execute(&mut *$tx).await.map_err(failed("catalog put"))?;
        Ok::<(), Error>(())
    }};
}

macro_rules! put_row {
    ($t:ty, $sql:literal, |$s:ident| [$($e:expr),+ $(,)?]) => {
        #[async_trait::async_trait]
        impl PutRow for $t {
            async fn put_tx(&self, tx: &mut SqliteConnection, _mem: &mut SessionMem) -> Result<()> {
                let $s = self;
                ex!(tx, $sql $(, $e)+)
            }
        }
    };
}

macro_rules! put_mem {
    ($t:ty, $m:ident) => {
        #[async_trait::async_trait]
        impl PutRow for $t {
            async fn put_tx(&self, _tx: &mut SqliteConnection, mem: &mut SessionMem) -> Result<()> {
                mem.$m(self.clone());
                Ok(())
            }
        }
    };
}

put_mem!(Table, put_table);
put_mem!(Head, put_head);
put_mem!(Version, put_version);
put_mem!(Recipe, put_recipe);
put_mem!(File, put_file);
put_mem!(Coverage, put_coverage);
put_row!(
    Job,
    "INSERT OR REPLACE INTO jobs VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23)",
    |s| [
        s.id,
        &s.name,
        s.status,
        s.submitted,
        s.started,
        s.finished,
        &s.git_commit,
        &s.git_dirty_hash,
        &s.bundle,
        &s.client_host,
        s.pinned,
        s.project_id,
        &s.ir,
        &s.targets,
        &s.inputs,
        &s.options,
        &s.workers,
        &s.error,
        &s.progress,
        &s.tlane,
        &s.trun,
        &s.tvar,
        &s.description
    ]
);
put_row!(Project, "INSERT OR REPLACE INTO projects VALUES (?1,?2,?3,?4,?5,?6)", |s| [
    s.id, &s.org, &s.name, &s.store, s.created, s.opened
]);
put_row!(Op, "INSERT OR REPLACE INTO ops VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)", |s| [
    s.op_key,
    &s.name,
    &s.code_hash,
    &s.packages,
    &s.reaches,
    &s.init,
    &s.args,
    s.defined_in_job,
    &s.doc,
    &s.returns,
    s.defined
]);
put_row!(Chain, "INSERT OR REPLACE INTO chains VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)", |s| [
    s.call_key,
    &s.owner_edge,
    s.op_key,
    s.block,
    s.kind,
    s.status,
    s.links as i64,
    s.job,
    s.seed
]);
put_row!(LinkRow, "INSERT OR REPLACE INTO links VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)", |s| [
    s.call_key,
    s.k as i64,
    s.key,
    s.prev_state,
    &s.state,
    s.state_at,
    s.input_digest,
    s.read_version as i64,
    &s.read_end,
    &s.reads,
    &s.rows,
    s.job,
    s.committed
]);
put_row!(ValueRow, r#"INSERT OR REPLACE INTO "values" VALUES (?1,?2,?3,?4,?5,?6,?7)"#, |s| [
    &s.edge_hash,
    s.op_key,
    s.call_key,
    &s.blob,
    &s.inline,
    s.job,
    s.committed
]);
put_row!(
    Pack,
    "INSERT INTO packs VALUES (?1,?2,?3,?4,?5,?6) \
     ON CONFLICT(id) DO UPDATE SET owner_ref = CASE WHEN packs.owner_ref = excluded.owner_ref THEN packs.owner_ref ELSE NULL END",
    |s| [s.id, &s.owner_ref, s.size as i64, s.tail_start as i64, s.tail_end as i64, s.version as i64]
);
put_row!(Run, "INSERT OR REPLACE INTO lsm_runs VALUES (?1,?2,?3,?4,?5,?6,?7)", |s| [
    &s.map,
    s.id,
    s.tier,
    s.keys as i64,
    s.tail_start as i64,
    s.tail_end as i64,
    s.retired
]);
put_row!(Node, "INSERT OR REPLACE INTO nodes VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)", |s| [
    &s.id, &s.host, &s.labels, s.cpu, s.gpu, &s.memory, &s.budget, &s.version, &s.token, s.started, s.seen,
    s.alive
]);
put_row!(Worker, "INSERT OR REPLACE INTO workers VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)", |s| [
    &s.node_id,
    s.process,
    &s.name,
    &s.env,
    s.cpu,
    s.gpu,
    &s.memory,
    &s.ops,
    &s.transport,
    s.started,
    s.alive,
    &s.status,
    &s.reason
]);
put_row!(Token, "INSERT OR REPLACE INTO tokens VALUES (?1,?2,?3,?4,?5,?6,?7,?8)", |s| [
    &s.id,
    &s.kind,
    &s.org,
    &s.hosts,
    &s.policy,
    &s.secret_hash,
    s.created,
    s.revoked
]);
put_row!(Secret, "INSERT OR REPLACE INTO secrets VALUES (?1,?2,?3,?4,?5)", |s| [
    &s.org, &s.name, &s.sealed, s.version, s.created
]);
put_row!(StoreRow, "INSERT OR REPLACE INTO stores VALUES (?1,?2,?3,?4,?5,?6,?7,?8)", |s| [
    &s.org,
    &s.target,
    &s.endpoint,
    &s.region,
    &s.access_key,
    &s.secret_sealed,
    s.allow_http,
    s.is_default
]);
put_row!(Edge, "INSERT OR REPLACE INTO edges VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)", |s| [
    s.job,
    &s.upstream,
    &s.downstream,
    &s.op,
    &s.label,
    s.rows_in,
    s.queued,
    s.read,
    s.starved_s,
    s.saturated_s,
    s.blocked_s
]);

pub(crate) async fn apply_edit(
    tx: &mut SqliteConnection,
    mem: &mut SessionMem,
    _table: TableId,
    edit: &CatalogEdit,
) -> Result<()> {
    match edit {
        CatalogEdit::Table(r) => {
            if r.dropped.is_some() {
                ex!(tx, "DELETE FROM sources WHERE source_id=?1", &r.name)?;
            }
            mem.put_table(r.clone());
            Ok(())
        }
        CatalogEdit::Job(r) => r.put_tx(tx, mem).await,
        CatalogEdit::Op(r) => r.put_tx(tx, mem).await,
        CatalogEdit::Recipe(r) => {
            for x in &mut mem.recipes {
                if x.table_id == r.table_id
                    && x.column_name == r.column_name
                    && x.op_key != r.op_key
                    && x.removed.is_none()
                {
                    x.removed = Some(r.defined);
                }
            }
            mem.put_recipe(r.clone());
            Ok(())
        }
        CatalogEdit::Pack(r) => r.put_tx(tx, mem).await,
        CatalogEdit::Token(r) => r.put_tx(tx, mem).await,
        CatalogEdit::Secret(r) => r.put_tx(tx, mem).await,
        CatalogEdit::Store(r) => r.put_tx(tx, mem).await,
        CatalogEdit::Edge(r) => r.put_tx(tx, mem).await,
    }
}

/// Idempotently adds nullable `tlane`, `trun`, and `tvar` columns to pre-existing `jobs` tables.
pub(crate) async fn migrate_jobs_columns(pool: &sqlx::SqlitePool) -> Result<()> {
    let rows = sqlx::query("PRAGMA table_info(jobs)")
        .fetch_all(pool)
        .await
        .map_err(failed("pragma table_info(jobs)"))?;
    let existing: std::collections::BTreeSet<String> =
        rows.iter().filter_map(|r| sqlx::Row::try_get::<String, _>(r, "name").ok()).collect();
    const COLS: &[(&str, &str)] = &[
        ("tlane", "ALTER TABLE jobs ADD COLUMN tlane TEXT"),
        ("trun", "ALTER TABLE jobs ADD COLUMN trun TEXT"),
        ("tvar", "ALTER TABLE jobs ADD COLUMN tvar TEXT"),
        ("description", "ALTER TABLE jobs ADD COLUMN description TEXT"),
    ];
    for &(col, ddl) in COLS {
        if !existing.contains(col) {
            sqlx::query(ddl).execute(pool).await.map_err(failed("migrate jobs column"))?;
        }
    }
    Ok(())
}
