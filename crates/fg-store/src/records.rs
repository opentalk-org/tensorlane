//! Generic catalog rows: every `Record` reads with `Catalog::rows` and upserts with
//! `Catalog::put` on either backend. A row lists its columns once (`columns!`); each value binds
//! with its SQL type, so Postgres sees typed nulls. Also the stateful-call reads (F3 chains, F4
//! the link holding a position), `keep` aliases and writer ranks.

use crate::Ctx;
use crate::catalog::{Catalog, i, now, on};
use fg_model::Result;
use fg_model::fleet::*;
use fg_model::ids::{FileId, JobId, Key, Pos, TableId};
use fg_model::part::ReadSpan;
use fg_model::record::*;
use futures::TryStreamExt;
use serde_json::Value;
use sqlx::postgres::PgRow;
use sqlx::sqlite::SqliteRow;
use sqlx::{AssertSqlSafe, Database, Decode, FromRow, Type, TypeInfo, ValueRef, query, query_as};

/// A value bound with its SQL type.
#[derive(Clone, Debug, PartialEq)]
pub enum V {
    I(Option<i64>),
    F(Option<f64>),
    T(Option<String>),
    B(Option<bool>),
    Y(Option<Vec<u8>>),
}

/// A field that binds as one catalog column.
pub trait ToV {
    fn v(&self) -> V;
    /// This type's null.
    fn null() -> V;
}

macro_rules! to_v {
    ($($t:ty: $var:ident, $f:expr;)+) => {$(
        impl ToV for $t {
            fn v(&self) -> V {
                let f: fn(&$t) -> _ = $f;
                V::$var(Some(f(self)))
            }
            fn null() -> V {
                V::$var(None)
            }
        }
    )+};
}

fn text<T: serde::Serialize>(t: &T) -> String {
    match serde_json::to_value(t).expect("rows serialize") {
        Value::String(s) => s,
        v => v.to_string(),
    }
}

to_v! {
    i64: I, |n| *n;
    u64: I, |n| i(*n);
    f64: F, |f| *f;
    bool: B, |b| *b;
    String: T, |s| s.clone();
    Vec<u8>: Y, |b| b.clone();
    Time: I, |t| t.0;
    TableId: I, |t| i(t.0);
    FileId: I, |f| i(f.0);
    JobId: T, |j| j.to_string();
    Key: T, |k| k.to_string();
    Args: T, text;
    TableKind: T, text;
    VersionKind: T, text;
    JobState: T, text;
    ChainKind: T, text;
    ChainStatus: T, text;
}

impl<T: ToV> ToV for Option<T> {
    fn v(&self) -> V {
        self.as_ref().map_or_else(T::null, ToV::v)
    }
    fn null() -> V {
        T::null()
    }
}

/// A row's columns, in the order `values` gives them.
pub trait Values: Record {
    const COLUMNS: &'static [&'static str];
    fn values(&self) -> Vec<V>;
}

macro_rules! columns {
    ($($t:ty: $($f:ident),+;)+) => {$(
        impl Values for $t {
            const COLUMNS: &'static [&'static str] = &[$(stringify!($f)),+];
            fn values(&self) -> Vec<V> {
                vec![$(self.$f.v()),+]
            }
        }
    )+};
}

columns! {
    Table: id, name, kind, defined, project_id, store, doc, index_cols, disk_cache, owner, definition,
        dropped, literal;
    Head: table_id, version, lance;
    Version: table_id, version, job, committed, rows, lance, kind, round;
    Recipe: table_id, column_name, op_key, job, defined, args, recipe, removed;
    Job: id, name, status, submitted, started, finished, git_commit, git_dirty_hash, bundle, client_host,
        pinned, project_id, ir, targets, inputs, options, workers, error, progress;
    File: table_id, id, fragment, column_name, op_key, value_type, version, rows, tail_start, tail_end,
        size, retired, extra;
    Coverage: table_id, fragment, column_name, op_key, files_read, sample, recipe;
    Project: id, org, name, store, created, opened;
    Op: op_key, name, code_hash, packages, reaches, init, args, defined_in_job, doc, returns, defined;
    Keep: op_key, kept_key, defined;
    Writer: table_id, name, rank, source, column_name, defined, dropped;
    Chain: call_key, table_id, op_key, block, kind, status, links, job, seed;
    LinkRow: call_key, k, key, prev_state, state, input_digest, read_version, read_end, reads, rows, job,
        committed;
    ValueRow: project_id, name, op_key, call_key, blob, inline, job, committed;
    Pack: id, table_id, size, tail_start, tail_end, version;
    Run: map, id, tier, keys, tail_start, tail_end, retired;
    Node: id, host, labels, cpu, gpu, memory, budget, version, token, started, seen, alive;
    Worker: node_id, process, name, env, cpu, gpu, memory, ops, transport, started, alive, status, reason;
    Token: id, kind, org, hosts, policy, secret_hash, created, revoked;
    Secret: org, name, sealed, version, created;
    StoreRow: org, target, endpoint, region, access_key, secret_sealed, allow_http, is_default;
    Edge: job, upstream, downstream, op, label, rows_in, queued, read, starved_s, saturated_s, blocked_s;
    Meta: key, value;
}

/// A row both backends read and write.
pub trait Row: Values + for<'r> FromRow<'r, SqliteRow> + for<'r> FromRow<'r, PgRow> {}
impl<R: Values + for<'r> FromRow<'r, SqliteRow> + for<'r> FromRow<'r, PgRow>> Row for R {}

/// Binds `values` in order on a query of either backend.
macro_rules! bind_values {
    ($q:expr, $values:expr) => {
        $values.into_iter().fold($q, |q, v| match v {
            $crate::records::V::I(x) => q.bind(x),
            $crate::records::V::F(x) => q.bind(x),
            $crate::records::V::T(x) => q.bind(x),
            $crate::records::V::B(x) => q.bind(x),
            $crate::records::V::Y(x) => q.bind(x),
        })
    };
}
pub(crate) use bind_values;

/// `INSERT … ON CONFLICT (key) DO UPDATE` of every column of `R`.
pub(crate) fn upsert<'q, R: Values, DB: Database>() -> sqlx::query::Query<'q, DB, DB::Arguments> {
    let q = |c: &str| format!("\"{c}\"");
    let columns: Vec<String> = R::COLUMNS.iter().map(|c| q(c)).collect();
    let marks: Vec<String> = (1..=columns.len()).map(|n| format!("${n}")).collect();
    let set: Vec<String> = R::COLUMNS
        .iter()
        .filter(|c| !R::KEY.contains(c))
        .map(|c| format!("{0} = excluded.{0}", q(c)))
        .collect();
    let key: Vec<String> = R::KEY.iter().map(|c| q(c)).collect();
    let sql = format!(
        "INSERT INTO \"{}\" ({}) VALUES ({}) ON CONFLICT ({}) DO UPDATE SET {}",
        R::TABLE,
        columns.join(", "),
        marks.join(", "),
        key.join(", "),
        set.join(", ")
    );
    query(AssertSqlSafe(sql))
}

/// `?` placeholders outside quotes become `$n`, for Postgres.
fn numbered(filter: &str) -> String {
    let (mut out, mut n, mut quoted) = (String::new(), 0, false);
    for ch in filter.chars() {
        match ch {
            '\'' => (quoted = !quoted, out.push(ch)).1,
            '?' if !quoted => (n += 1, out.push_str(&format!("${n}"))).1,
            c => out.push(c),
        }
    }
    out
}

fn json_v(v: &Value) -> V {
    match v {
        Value::Bool(b) => V::B(Some(*b)),
        Value::Number(n) => n.as_i64().map_or(V::F(n.as_f64()), |n| V::I(Some(n))),
        Value::String(s) => V::T(Some(s.clone())),
        Value::Null => V::T(None),
        v => V::T(Some(v.to_string())),
    }
}

/// The text form of a position that orders as positions do (`links.read_end`): each part
/// sign-flipped as 16 hex digits, joined by `.`.
pub fn pos_key(pos: &Pos) -> String {
    let parts: Vec<String> = pos.0.iter().map(|p| format!("{:016x}", (*p as u64) ^ (1 << 63))).collect();
    parts.join(".")
}

/// The span of `reads` (JSON) for `producer`, when it read `pos` or ran to its end before it.
fn holds(reads: &str, producer: u32, pos: &Pos) -> Result<bool> {
    let spans: Vec<ReadSpan> = serde_json::from_str(reads).ctx("links.reads")?;
    Ok(spans.iter().any(|s| s.producer == producer && (s.end || s.hi.as_ref().is_some_and(|hi| hi >= pos))))
}

/// One row as JSON scalars, by the SQL type of each value.
fn json_row<R: sqlx::Row>(row: &R) -> Result<Vec<Value>>
where
    usize: sqlx::ColumnIndex<R>,
    for<'r> i32: Decode<'r, R::Database> + Type<R::Database>,
    for<'r> i64: Decode<'r, R::Database> + Type<R::Database>,
    for<'r> f64: Decode<'r, R::Database> + Type<R::Database>,
    for<'r> bool: Decode<'r, R::Database> + Type<R::Database>,
    for<'r> String: Decode<'r, R::Database> + Type<R::Database>,
{
    let value = |c: usize| -> std::result::Result<Value, sqlx::Error> {
        let raw = row.try_get_raw(c)?;
        let ty = (!raw.is_null()).then(|| raw.type_info().name().to_owned());
        Ok(match ty.as_deref() {
            None => Value::Null,
            Some("INTEGER" | "INT8") => Value::from(row.try_get::<i64, _>(c)?),
            Some("INT4") => Value::from(row.try_get::<i32, _>(c)?),
            Some("BOOLEAN" | "BOOL") => Value::Bool(row.try_get::<bool, _>(c)?),
            Some("REAL" | "FLOAT8") => Value::from(row.try_get::<f64, _>(c)?),
            Some(_) => Value::String(row.try_get_unchecked::<String, _>(c)?),
        })
    };
    (0..row.len()).map(|c| value(c).ctx("catalog")).collect()
}

impl Catalog {
    /// The rows of `sql` as JSON scalars (JSON values as text). SQLite's `json_group_array`,
    /// `json_object` and `json_extract(c, '$.k')` become Postgres's `json_agg`,
    /// `json_build_object` and `json_extract_path_text(c::json, 'k')`.
    pub(crate) async fn json_rows(&self, sql: &str) -> Result<Vec<Vec<Value>>> {
        on!(self, p => {
            let pg = matches!(self.pool, crate::catalog::Pool::Pg(_));
            let sql = match pg {
                true => {
                    let sql = sql.replace("json_group_array(", "json_agg(").replace("json_object(", "json_build_object(");
                    sql.replace("json_extract(value_type, '$.", "json_extract_path_text(value_type::json, '")
                }
                false => sql.to_owned(),
            };
            let rows = query(AssertSqlSafe(sql)).fetch_all(p).await.ctx("catalog")?;
            rows.iter().map(json_row).collect()
        })
    }

    /// The Lance version under catalog version `v` of `t` (O-D1); none for an unknown version.
    pub async fn lance_version(&self, t: TableId, v: u64) -> Result<Option<u64>> {
        let sql = "SELECT lance FROM versions WHERE table_id = $1 AND version = $2";
        let row = on!(self, p => query_as::<_, (i64,)>(sql).bind(t).bind(i(v)).fetch_optional(p).await);
        Ok(row.ctx("catalog")?.map(|r| r.0 as u64))
    }

    /// A generic read (`Query`): `SELECT * FROM <R> [WHERE …] [ORDER BY …] [LIMIT …]`.
    pub async fn rows<R: Row>(&self, q: fg_model::record::Query) -> Result<Vec<R>> {
        let mut sql = format!("SELECT * FROM \"{}\"", R::TABLE);
        if let Some(f) = &q.filter {
            sql += &format!(" WHERE {}", numbered(f));
        }
        if let Some(o) = &q.order {
            sql += &format!(" ORDER BY {o}");
        }
        if let Some(n) = q.limit {
            sql += &format!(" LIMIT {n}");
        }
        let values: Vec<V> = q.binds.iter().map(json_v).collect();
        on!(self, p => bind_values!(query_as(AssertSqlSafe(&*sql)), values.clone()).fetch_all(p).await)
            .ctx("catalog")
    }

    /// A generic delete: `DELETE FROM <R> WHERE <filter>`; the number of rows deleted. A query
    /// without a filter deletes nothing (refused), so a missing filter never empties a table.
    pub async fn delete<R: Row>(&self, q: fg_model::record::Query) -> Result<u64> {
        let Some(f) = &q.filter else { return Err(fg_model::Error::Invalid("delete needs a filter".into())) };
        let sql = format!("DELETE FROM \"{}\" WHERE {}", R::TABLE, numbered(f));
        let values: Vec<V> = q.binds.iter().map(json_v).collect();
        let done = on!(self, p => bind_values!(query(AssertSqlSafe(&*sql)), values.clone()).execute(p).await
            .map(|r| r.rows_affected()));
        done.ctx("catalog")
    }

    /// Upserts `rows` by their key, in one transaction.
    pub async fn put<R: Row>(&self, rows: &[R]) -> Result<()> {
        on!(self, p => {
            let mut tx = p.begin().await.ctx("catalog")?;
            for r in rows {
                bind_values!(upsert::<R, _>(), r.values()).execute(&mut *tx).await.ctx("catalog")?;
            }
            tx.commit().await.ctx("catalog")
        })
    }

    /// F3: the chains of `keys`, in one query.
    pub async fn chains(&self, keys: &[Key]) -> Result<Vec<Chain>> {
        if keys.is_empty() {
            return Ok(vec![]);
        }
        let marks: Vec<String> = (1..=keys.len()).map(|n| format!("${n}")).collect();
        let sql = format!("SELECT * FROM chains WHERE call_key IN ({}) ORDER BY call_key", marks.join(", "));
        on!(self, p => {
            let q = keys.iter().fold(query_as(AssertSqlSafe(&*sql)), |q, k| q.bind(*k));
            q.fetch_all(p).await
        })
        .ctx("catalog")
    }

    /// F4: the first link of chain `call` whose read of `producer` holds `pos`: its span reaches
    /// `pos`, or it read the producer to its end. Links stream in `k` order from the first whose
    /// `read_end` (`pos_key`) is at or past `pos`.
    pub async fn link_at(&self, call: Key, producer: u32, pos: &Pos) -> Result<Option<LinkRow>> {
        let from = "SELECT * FROM links WHERE call_key = $1 AND read_end >= $2 ORDER BY k";
        let last = "SELECT * FROM links WHERE call_key = $1 ORDER BY k DESC LIMIT 1";
        let found = on!(self, p => {
            let mut links = query_as::<_, LinkRow>(from).bind(call).bind(pos_key(pos)).fetch(p);
            let mut found = None;
            while let Some(l) = links.try_next().await.ctx("catalog")? {
                if holds(&l.reads, producer, pos)? {
                    found = Some(l);
                    break;
                }
            }
            match found {
                Some(l) => Some(l),
                None => query_as::<_, LinkRow>(last).bind(call).fetch_optional(p).await.ctx("catalog")?,
            }
        });
        match found {
            Some(l) if holds(&l.reads, producer, pos)? => Ok(Some(l)),
            _ => Ok(None),
        }
    }

    /// The keys each recipe's op key keeps (`keep=`), for the overlay mask; one query.
    pub async fn keep_map(
        &self,
        recipes: &[fg_model::record::Recipe],
    ) -> Result<std::collections::BTreeMap<Key, Vec<Key>>> {
        let keys: Vec<String> = recipes.iter().map(|r| format!("'{}'", r.op_key)).collect();
        let mut out = std::collections::BTreeMap::<Key, Vec<Key>>::new();
        if keys.is_empty() {
            return Ok(out);
        }
        let sql = format!("SELECT op_key, kept_key FROM keeps WHERE op_key IN ({})", keys.join(","));
        let rows = on!(self, p => query_as::<_, (Key, Key)>(sqlx::AssertSqlSafe(&*sql)).fetch_all(p).await);
        rows.ctx("catalog")?.into_iter().for_each(|(k, v)| out.entry(k).or_default().push(v));
        Ok(out)
    }

    /// The op keys `op` keeps (`keep=`), oldest first.
    pub async fn keeps(&self, op: Key) -> Result<Vec<Key>> {
        let sql = "SELECT kept_key FROM keeps WHERE op_key = $1 ORDER BY defined, kept_key";
        let rows = on!(self, p => query_as::<_, (Key,)>(sql).bind(op).fetch_all(p).await).ctx("catalog")?;
        Ok(rows.into_iter().map(|r| r.0).collect())
    }

    /// The rank of writer `writer` of `t`: its own, or the next unused one (never reused, even
    /// after a drop). A new writer's row is completed by `put`.
    pub async fn rank(&self, t: TableId, writer: &str) -> Result<i64> {
        let add = "INSERT INTO writers (table_id, name, rank, source, defined)
            SELECT $1, $2, coalesce(max(rank), 0) + 1, '', $3 FROM writers WHERE table_id = $1
            ON CONFLICT (table_id, name) DO NOTHING";
        let get = "SELECT rank FROM writers WHERE table_id = $1 AND name = $2";
        let (rank,) = on!(self, p => {
            let mut tx = p.begin().await.ctx("catalog")?;
            query(add).bind(t).bind(writer).bind(now()).execute(&mut *tx).await.ctx("catalog")?;
            let rank = query_as::<_, (i64,)>(get).bind(t).bind(writer).fetch_one(&mut *tx).await;
            tx.commit().await.ctx("catalog")?;
            rank.ctx("catalog")?
        });
        Ok(rank)
    }
}
