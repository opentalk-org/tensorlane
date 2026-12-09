//! Generic SQLite upsert/bind helpers and `CatalogEdit` for `catalog::Catalog`.

use fg_model::fleet::{
    Chain, Edge, Keep, LinkRow, Node, Op, Pack, Project, Run, Secret, StoreRow, Token, ValueRow, Worker,
    Writer,
};
use fg_model::ids::{FileId, TableId};
use fg_model::record::{Coverage, File, Head, Job, Recipe, Record, Table, Time, Version};
use fg_model::{Error, Result};
use sqlx::{Sqlite, SqliteConnection, query};

pub(crate) const PROJECT: TableId = TableId(0);

#[derive(Clone, Debug)]
pub(crate) enum CatalogEdit {
    Table(Table),
    Job(Job),
    Op(Op),
    Recipe(Recipe),
    RemoveRecipe { column: String, at: Time },
    RenameColumn { old: String, new: String },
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
pub trait PutRow: Record + Sync {
    async fn put_tx(&self, tx: &mut SqliteConnection) -> Result<()>;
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
            async fn put_tx(&self, tx: &mut SqliteConnection) -> Result<()> {
                let $s = self;
                ex!(tx, $sql $(, $e)+)
            }
        }
    };
}

put_row!(Table, "INSERT OR REPLACE INTO tables VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)", |s| [
    s.id,
    &s.name,
    s.kind,
    s.defined,
    s.project_id,
    &s.store,
    &s.doc,
    &s.index_cols,
    s.disk_cache,
    &s.owner,
    &s.definition,
    s.dropped,
    s.literal
]);
put_row!(Head, "INSERT OR REPLACE INTO heads VALUES (?1,?2,?3)", |s| [
    s.table_id,
    s.version as i64,
    s.lance as i64
]);
put_row!(Version, "INSERT OR REPLACE INTO versions VALUES (?1,?2,?3,?4,?5,?6,?7,?8)", |s| [
    s.table_id,
    s.version as i64,
    s.job,
    s.committed,
    s.rows as i64,
    s.lance as i64,
    s.kind,
    s.round
]);
put_row!(Recipe, "INSERT OR REPLACE INTO recipes VALUES (?1,?2,?3,?4,?5,?6,?7,?8)", |s| [
    s.table_id,
    &s.column_name,
    s.op_key,
    s.job,
    s.defined,
    &s.args,
    &s.recipe,
    s.removed
]);
put_row!(
    Job,
    "INSERT OR REPLACE INTO jobs VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19)",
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
        &s.progress
    ]
);
put_row!(File, "INSERT OR REPLACE INTO files VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)", |s| [
    s.table_id,
    s.id,
    s.fragment,
    &s.column_name,
    s.op_key,
    &s.value_type,
    s.version as i64,
    s.rows as i64,
    s.tail_start as i64,
    s.tail_end as i64,
    s.size as i64,
    s.retired,
    &s.extra,
    &s.span
]);
put_row!(Coverage, "INSERT OR REPLACE INTO coverage VALUES (?1,?2,?3,?4,?5,?6,?7)", |s| [
    s.table_id,
    s.fragment,
    &s.column_name,
    s.op_key,
    &s.files_read,
    &s.sample,
    &s.recipe
]);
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
put_row!(Keep, "INSERT OR REPLACE INTO keeps VALUES (?1,?2,?3)", |s| [s.op_key, s.kept_key, s.defined]);
put_row!(Writer, "INSERT OR REPLACE INTO writers VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)", |s| [
    s.table_id,
    &s.name,
    s.rank,
    &s.source,
    &s.column_name,
    s.defined,
    s.dropped,
    &s.ir,
    &s.bundle
]);
put_row!(Chain, "INSERT OR REPLACE INTO chains VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)", |s| [
    s.call_key,
    s.table_id,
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
put_row!(ValueRow, r#"INSERT OR REPLACE INTO "values" VALUES (?1,?2,?3,?4,?5,?6,?7,?8)"#, |s| [
    s.project_id,
    &s.name,
    s.op_key,
    s.call_key,
    &s.blob,
    &s.inline,
    s.job,
    s.committed
]);
put_row!(Pack, "INSERT OR REPLACE INTO packs VALUES (?1,?2,?3,?4,?5,?6)", |s| [
    s.id,
    s.table_id,
    s.size as i64,
    s.tail_start as i64,
    s.tail_end as i64,
    s.version as i64
]);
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

pub(crate) async fn apply_edit(tx: &mut SqliteConnection, table: TableId, edit: &CatalogEdit) -> Result<()> {
    match edit {
        CatalogEdit::Table(r) => {
            if r.dropped.is_some() {
                ex!(tx, "DELETE FROM sources WHERE source_id=?1", format!("t{}", r.id.0))?;
            }
            r.put_tx(tx).await
        }
        CatalogEdit::Job(r) => r.put_tx(tx).await,
        CatalogEdit::Op(r) => r.put_tx(tx).await,
        CatalogEdit::Recipe(r) => {
            ex!(
                tx,
                "UPDATE recipes SET removed=?1 WHERE table_id=?2 AND column_name=?3 AND op_key!=?4 AND removed IS NULL",
                r.defined,
                r.table_id,
                &r.column_name,
                r.op_key
            )?;
            r.put_tx(tx).await
        }
        CatalogEdit::Pack(r) => r.put_tx(tx).await,
        CatalogEdit::Token(r) => r.put_tx(tx).await,
        CatalogEdit::Secret(r) => r.put_tx(tx).await,
        CatalogEdit::Store(r) => r.put_tx(tx).await,
        CatalogEdit::Edge(r) => r.put_tx(tx).await,
        CatalogEdit::RemoveRecipe { column, at } => ex!(
            tx,
            "UPDATE recipes SET removed=?1 WHERE table_id=?2 AND column_name=?3 AND removed IS NULL",
            *at,
            table,
            column
        ),
        CatalogEdit::RenameColumn { old, new } => {
            ex!(
                tx,
                "UPDATE recipes SET column_name=?1 WHERE table_id=?2 AND column_name=?3",
                new,
                table,
                old
            )?;
            ex!(tx, "UPDATE files SET column_name=?1 WHERE table_id=?2 AND column_name=?3", new, table, old)?;
            ex!(
                tx,
                "UPDATE coverage SET column_name=?1 WHERE table_id=?2 AND column_name=?3",
                new,
                table,
                old
            )
        }
    }
}

pub(crate) async fn retire_file(tx: &mut SqliteConnection, id: FileId, ver: u64) -> Result<()> {
    ex!(tx, "UPDATE files SET retired=?1 WHERE id=?2 AND retired IS NULL", ver as i64, id)
}
