//! System tables (`fg.*`). `fg.errors`, `fg.calls` and `fg.logs` are store datasets read through the
//! overlay; the others come through one generic catalog provider (`fg.projects`, `fg.nodes` scoped
//! to the org): an Arrow schema and one catalog query per table, nested columns as JSON text, rows
//! through `arrow-json`. Rows are collected before an outer filter or limit (system-tables.md).

use crate::Ctx;
use crate::catalog::{Catalog, on};
use crate::objstore::Store;
use crate::overlay::OverlayTable;
use crate::serve::Session;
use arrow_array::{ArrayRef, RecordBatch, StringArray, cast::AsArray, new_null_array};
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use async_trait::async_trait;
use datafusion::arrow::compute::cast;
use datafusion::catalog::{MemTable, SchemaProvider, TableProvider};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::prelude::{SessionContext, ident, lit};
use datafusion::scalar::ScalarValue;
use fg_model::ids::{JobId, Pos, TableId, pos_type};
use fg_model::record::TableKind;
use fg_model::{Error, Result};
use lance::deps::datafusion;
use serde_json::{Map, Value};
use sqlx::query_scalar;
use std::sync::Arc;

/// `(name, columns, catalog query)`. Columns are `name type`, `?` marking nullable ones.
const TABLES: &[(&str, &str, &str)] = &[
    (
        "versions",
        "table_name utf8, version i64, job utf8?, committed ts?, rows i64",
        "SELECT t.name, v.version, v.job, v.committed, CASE WHEN v.rows > 0 THEN v.rows ELSE coalesce(cf.n, 0) END \
         FROM versions v JOIN tables t ON t.id = v.table_id LEFT JOIN (SELECT table_id, version, \
         CAST(max(n) AS BIGINT) AS n FROM (SELECT table_id, version, sum(rows) AS n FROM files \
         WHERE column_name IS NOT NULL GROUP BY table_id, version, column_name) c GROUP BY table_id, version) cf \
         ON cf.table_id = v.table_id AND cf.version = v.version WHERE t.kind <> 'system' AND v.kind <> 'system' \
         ORDER BY t.name, v.version",
    ),
    (
        "recipes",
        "table_name utf8, column utf8, op_key utf8?, job utf8?, defined ts?, current bool",
        "SELECT t.name, r.column_name, r.op_key, r.job, r.defined, r.defined =
           (SELECT max(defined) FROM recipes WHERE table_id = r.table_id AND column_name = r.column_name)
         FROM recipes r JOIN tables t ON t.id = r.table_id ORDER BY t.name, r.column_name, r.defined",
    ),
    (
        "tables",
        "name utf8, kind utf8, doc utf8?, op utf8?, columns columns?, rows u64?, bytes u64?,
         defined_in_job utf8?, defined ts?, project utf8, org utf8, shared list",
        "SELECT t.name, t.kind, NULL,
           (SELECT source FROM writers WHERE table_id = t.id AND dropped IS NULL ORDER BY rank LIMIT 1),
           coalesce((SELECT json_group_array(json_object('name', r.column_name, 'type',
              (SELECT json_extract(value_type, '$.data_type') || '' FROM files f WHERE f.table_id = r.table_id
               AND f.column_name = r.column_name AND f.op_key = r.op_key ORDER BY version DESC LIMIT 1),
              'op', (SELECT name FROM ops WHERE op_key = r.op_key ORDER BY defined DESC LIMIT 1)))
            FROM recipes r WHERE r.table_id = t.id AND substr(r.column_name, 1, 1) <> '_' AND r.defined = (SELECT max(defined) FROM recipes
              WHERE table_id = r.table_id AND column_name = r.column_name)), '[]'),
           NULL, NULL, (SELECT job FROM recipes WHERE table_id = t.id ORDER BY defined DESC LIMIT 1),
           t.defined, 'local', 'local', '[]'
         FROM tables t WHERE t.kind <> 'system' AND t.dropped IS NULL AND substr(t.name, 1, 1) <> '_' ORDER BY t.name",
    ),
    (
        "jobs",
        "id utf8, name utf8?, status utf8, submitted ts?, started ts?, finished ts?, git_commit utf8?,
         git_dirty_hash utf8?, bundle utf8?, client_host utf8?, targets list?, pinned bool, inputs inputs?",
        "SELECT id, name, status, submitted, started, finished, git_commit, git_dirty_hash, bundle,
           client_host, targets, pinned, inputs FROM jobs ORDER BY submitted",
    ),
    (
        "ops",
        "name utf8, op_key utf8, code_hash utf8, packages utf8?, reaches list?, init utf8?, args utf8?,
         defined_in_job utf8?, doc utf8?, current bool, keeps utf8?",
        "SELECT o.name, o.op_key, o.code_hash, o.packages, o.reaches, o.init, o.args, o.defined_in_job, o.doc,
           EXISTS (SELECT 1 FROM recipes r WHERE r.op_key = o.op_key AND r.removed IS NULL AND r.defined =
             (SELECT max(defined) FROM recipes WHERE table_id = r.table_id AND column_name = r.column_name))
           OR (NOT EXISTS (SELECT 1 FROM recipes r WHERE r.op_key = o.op_key)
             AND o.defined = (SELECT max(defined) FROM ops WHERE name = o.name)),
           (SELECT kept_key FROM keeps k WHERE k.op_key = o.op_key ORDER BY k.defined DESC LIMIT 1)
         FROM ops o ORDER BY o.name, o.defined",
    ),
    (
        "workers",
        "name utf8, process utf8, host utf8?, env utf8?, cpu f64?, gpu f64?, memory utf8?, ops list?,
         transport utf8?, started ts?, alive bool, status utf8, reason utf8?",
        "SELECT w.name, CAST(w.process AS TEXT), n.host, w.env, w.cpu, w.gpu, w.memory, w.ops, w.transport,
           w.started, w.alive, w.status, w.reason
         FROM workers w LEFT JOIN nodes n ON n.id = w.node_id ORDER BY w.name, w.process",
    ),
    (
        "edges",
        "job utf8, upstream utf8?, downstream utf8, op utf8?, label list?, rows_in u64?, queued u64?,
         read u64?, starved_s f64?, saturated_s f64?, blocked_s f64?",
        "SELECT job, upstream, downstream, op, label, rows_in, queued, read, starved_s, saturated_s, blocked_s
         FROM edges ORDER BY job, upstream, downstream",
    ),
    (
        "projects",
        "name utf8, org utf8, store utf8, created ts?, opened ts?",
        "SELECT name, org, store, created, opened FROM projects ORDER BY org, name",
    ),
    (
        "nodes",
        "id utf8, host utf8, labels list?, cpu f64?, gpu f64?, memory utf8?, budget utf8?, started ts?,
         alive bool, leases leases?, version utf8?",
        "SELECT id, host, labels, cpu, gpu, memory, budget, started, alive, NULL, version FROM nodes ORDER BY id",
    ),
];

fn data_type(name: &str) -> DataType {
    let field = |n: &str, t: DataType, null: bool| Field::new(n, t, null);
    let structs = |f: &[Field]| {
        DataType::List(Arc::new(Field::new_list_field(DataType::Struct(f.to_vec().into()), true)))
    };
    match name {
        "utf8" => DataType::Utf8,
        "i64" => DataType::Int64,
        "f64" => DataType::Float64,
        "u32" => DataType::UInt32,
        "u64" => DataType::UInt64,
        "bool" => DataType::Boolean,
        "ts" => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        "map" => {
            let entries =
                Fields::from(vec![field("key", DataType::Utf8, false), field("value", DataType::Utf8, true)]);
            DataType::Map(Arc::new(Field::new("entries", DataType::Struct(entries), false)), false)
        }
        "list" => DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
        "columns" => structs(&["name", "type", "op", "doc"].map(|n| field(n, DataType::Utf8, n != "name"))),
        "inputs" => structs(
            &["node", "table", "version", "value"]
                .map(|n| field(n, if n == "version" { DataType::UInt64 } else { DataType::Utf8 }, true)),
        ),
        "leases" => {
            let set = |n| field(n, if n == "set" { DataType::Utf8 } else { DataType::UInt32 }, false);
            let sets = structs(&["set", "lo", "hi"].map(set));
            let lease = [
                ("org", DataType::Utf8, false),
                ("project", DataType::Utf8, false),
                ("job", DataType::Utf8, false),
                ("generation", DataType::UInt64, true),
                ("sets", sets, true),
            ];
            let lease = lease.map(|(n, t, null)| field(n, t, null));
            structs(&lease)
        }
        t => unreachable!("system column type {t}"),
    }
}

/// The schema of `columns`, plus the nullable provider identity `_id` and `_pos`.
pub fn schema(columns: &str) -> Schema {
    let mut fields: Vec<Field> = columns
        .split(',')
        .map(|c| {
            let (name, ty) = c.trim().split_once(' ').expect("`name type`");
            let (ty, null) = ty.strip_suffix('?').map_or((ty, false), |t| (t, true));
            Field::new(name, data_type(ty), null)
        })
        .collect();
    fields.push(Field::new("_id", DataType::Utf8, true));
    fields.push(Field::new("_pos", pos_type(), true));
    Schema::new(fields)
}

/// The rows of system table `name`.
pub async fn rows(catalog: &Catalog, name: &str) -> Result<Option<RecordBatch>> {
    rows_as(catalog, None, name, &Session::default()).await
}

/// The rows of `name` as `session` sees them: its org's projects, its tokens' nodes, the org's leases.
async fn rows_as(
    catalog: &Catalog,
    store: Option<&Store>,
    name: &str,
    session: &Session,
) -> Result<Option<RecordBatch>> {
    let Some((_, columns, sql)) = TABLES.iter().find(|t| t.0 == name) else {
        return Ok(None);
    };
    let schema = Arc::new(schema(columns));
    if name == "versions" {
        type Row = (String, i64, Option<String>, Option<i64>, i64);
        let r: Vec<Row> = on!(catalog, p => sqlx::query_as(*sql).fetch_all(p).await).ctx("fg.versions")?;
        let (n, ts) = (r.len(), arrow_array::TimestampMicrosecondArray::from_iter(r.iter().map(|x| x.3)));
        let cols: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from_iter_values(r.iter().map(|x| &x.0))),
            Arc::new(arrow_array::Int64Array::from_iter_values(r.iter().map(|x| x.1))),
            Arc::new(StringArray::from_iter(r.iter().map(|x| x.2.as_deref()))),
            Arc::new(ts.with_timezone("UTC")),
            Arc::new(arrow_array::Int64Array::from_iter_values(r.iter().map(|x| x.4))),
            new_null_array(&DataType::Utf8, n),
            new_null_array(&pos_type(), n),
        ];
        return Ok(Some(RecordBatch::try_new(schema, cols)?));
    }
    let mut objects = vec![];
    // A cluster's projects are listed in its own catalog.
    let listing = match (&session.fleet, name) {
        (Some(fleet), "projects") => fleet.catalog(),
        _ => catalog,
    };
    for row in listing.json_rows(sql).await? {
        let mut object = Map::new();
        for (value, field) in row.into_iter().zip(schema.fields()) {
            let value = match (value, field.data_type()) {
                (Value::Number(n), DataType::Boolean) => Value::Bool(n.as_i64() != Some(0)),
                (Value::String(text), DataType::List(_) | DataType::Struct(_)) => {
                    serde_json::from_str(&text).ctx("system table")?
                }
                (value, _) => value,
            };
            object.insert(field.name().clone(), value);
        }
        objects.push(object);
    }
    for o in objects.iter_mut().filter(|_| name == "tables") {
        if let Some(source) = o["op"].as_str().filter(|s| s.starts_with('_')).map(str::to_owned) {
            o.insert("op".into(), writer_op(catalog, source).await?.map_or(Value::Null, Value::String));
        }
        let Some(store) = store else { continue };
        let (mut columns, rows) =
            crate::serve::data_columns(store, catalog, o["name"].as_str().unwrap_or("")).await?;
        columns.extend(o["columns"].as_array().into_iter().flatten().cloned());
        o.insert("columns".into(), Value::Array(columns));
        o.insert("rows".into(), rows.map_or(Value::Null, Value::from));
    }
    let org = session.org.as_deref();
    if let Some(org) = org {
        let sql =
            "SELECT n.id FROM nodes n JOIN tokens t ON t.id = n.token WHERE t.org IS NULL OR t.org = $1";
        let nodes: Vec<String> = match name {
            "nodes" => on!(catalog, p => query_scalar(sql).bind(org).fetch_all(p).await).ctx("fg.nodes")?,
            _ => vec![],
        };
        objects.retain(|o| match name {
            "projects" => o["org"] == org,
            "nodes" => nodes.iter().any(|n| o["id"] == n.as_str()),
            _ => true,
        });
    }
    for node in objects.iter_mut().filter(|_| name == "nodes") {
        let id = node["id"].clone();
        let held = session.leases.iter().filter(|l| id == l.node.as_str() && org.is_none_or(|o| o == l.org));
        node.insert("leases".into(), serde_json::to_value(held.collect::<Vec<_>>()).ctx("fg.nodes")?);
    }
    let mut decoder = arrow_json::ReaderBuilder::new(schema.clone()).build_decoder()?;
    decoder.serialize(&objects)?;
    let batch = decoder.flush()?.unwrap_or_else(|| RecordBatch::new_empty(schema));
    Ok(Some(batch))
}

/// The op of a writer's unnamed `source` (an op output, `_<hash>`): `fg.tables.op` names it.
async fn writer_op(catalog: &Catalog, source: String) -> Result<Option<String>> {
    use fg_logic::ir::{GraphSpec, Name, Node};
    let sql = "SELECT ir FROM writers WHERE source = $1 AND ir IS NOT NULL LIMIT 1";
    let ir: Option<String> =
        on!(catalog, p => query_scalar(sql).bind(&source).fetch_optional(p).await).ctx("fg.tables")?;
    let graph = ir.and_then(|ir| GraphSpec::decode(ir.as_bytes()).ok());
    Ok(graph.and_then(|g| match g.nodes.get(&Name::Rows(source)) {
        Some(Node::Rows { op, .. }) => Some(op.name.clone()),
        _ => None,
    }))
}

/// The system datasets: call records committed in rounds like table files (core-model §2), written
/// by nodes (`dataset_rows`) on the publish stream of the table they compute (contracts K9).
pub const ERRORS: &str = "fg.errors";
pub const CALLS: &str = "fg.calls";
pub const LOGS: &str = "fg.logs";

/// `(name, columns before _id and _pos)`; a dataset stores all but `UNSTORED`.
pub(crate) const DATASETS: [(&str, &str); 3] = [
    (ERRORS, "job utf8?, op utf8?, call utf8?, attempts u32?, error_type utf8?, message utf8?, traceback utf8?, time ts?"),
    (
        CALLS,
        "id utf8?, job utf8?, op utf8?, op_key utf8?, call_key utf8?, partition u32?, worker utf8?, attempt u32?,
         started ts?, finished ts?, status utf8?, rows_in u64?, rows_out u64?, rows_cached u64?, cursor utf8?,
         gpu_seconds f64?, wait_s f64?, blob_s f64?, worker_s f64?, transfer_s f64?, bytes_in u64?, bytes_out u64?,
         args map?",
    ),
    (LOGS, "job utf8?, op utf8?, worker utf8?, process utf8?, time ts?, stream utf8?, line utf8?"),
];
const UNSTORED: &[&str] = &["cursor"];

fn columns(name: &str) -> &'static str {
    DATASETS.iter().find(|d| d.0 == name).expect("a system dataset").1
}

/// The schema dataset `name` stores (all its columns but `UNSTORED` ones).
pub fn stored_schema(name: &str) -> Schema {
    let all = schema(columns(name));
    Schema::new(
        all.fields().iter().filter(|f| !UNSTORED.contains(&f.name().as_str())).cloned().collect::<Fields>(),
    )
}

/// Dataset `name` as `stored` holds it, NULL for unstored columns, so a view over it plans before rows.
pub fn full(name: &str, stored: Arc<dyn TableProvider>) -> Result<Arc<dyn TableProvider>> {
    let have = stored.schema();
    let null = |f: &Field| ScalarValue::try_from(f.data_type()).map(|n| lit(n).alias(f.name()));
    let kept = |f: &Field| have.field_with_name(f.name()).is_ok() && !UNSTORED.contains(&f.name().as_str());
    let all = schema(columns(name));
    let exprs = all.fields().iter().map(|f| if kept(f) { Ok(ident(f.name())) } else { null(f) });
    let frame = SessionContext::new().read_table(stored).ctx(name)?;
    Ok(Arc::new(crate::classify::Opaque(
        frame.select(exprs.collect::<DfResult<Vec<_>>>().ctx(name)?).ctx(name)?.into_view(),
    )))
}

/// The table of system dataset `name` (`ERRORS`, `CALLS`, `LOGS`), created on first use.
pub async fn system_table(catalog: &Catalog, name: &str) -> Result<TableId> {
    columns(name);
    catalog.table(name, TableKind::System).await
}

/// Rows of dataset `name` from job `job`'s records: stored columns cast (else null), `_id` (and
/// `fg.calls.id` `call-<job>-<_id>`) from the records, `_pos` `[block, i]` from `at`.
pub fn dataset_rows(name: &str, records: &RecordBatch, job: JobId, at: (i64, i64)) -> Result<RecordBatch> {
    let n = records.num_rows();
    let no_ids = || Error::Invalid(format!("{name} records lack _id"));
    let ids = cast(records.column_by_name("_id").ok_or_else(no_ids)?, &DataType::Utf8)?;
    let call = |i: Option<&str>| i.map(|i| format!("call-{}-{i}", job.0));
    let ids: ArrayRef = match name {
        CALLS => Arc::new(ids.as_string::<i32>().iter().map(call).collect::<StringArray>()),
        _ => ids,
    };
    let pos: Vec<Pos> = (at.1..at.1 + n as i64).map(|i| Pos(vec![at.0, i])).collect();
    let mut fields = stored_schema(name).fields().to_vec();
    let mut columns: Vec<ArrayRef> = vec![];
    for f in &fields {
        columns.push(match (f.name().as_str(), records.column_by_name(f.name())) {
            ("job", _) => Arc::new(StringArray::from_iter_values(std::iter::repeat_n(job.to_string(), n))),
            ("_id", _) | ("id", None) => ids.clone(),
            ("_pos", _) => Arc::new(Pos::to_arrow(&pos)),
            (_, Some(c)) => cast(c, f.data_type())?,
            (_, None) => new_null_array(f.data_type(), n),
        });
    }
    let last = fields.len() - 1;
    fields[last] = Arc::new(Field::new("_pos", pos_type(), true));
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

/// The `fg` schema, as `session` sees it (`rows_as`).
#[derive(Debug)]
pub(crate) struct Fg {
    store: Store,
    catalog: Catalog,
    session: Session,
}

impl Fg {
    pub(crate) fn new(store: Store, catalog: Catalog, session: Session) -> Fg {
        Fg { store, catalog, session }
    }

    /// Dataset `name` through the overlay, unstored columns as nulls; no rows before its first commit.
    async fn dataset(&self, name: &str) -> Result<Arc<dyn TableProvider>> {
        let all = Arc::new(schema(columns(name)));
        let head = match self.catalog.table_id(name).await? {
            Some(t) => self.catalog.head(t).await?.map(|v| (t, v)),
            None => None,
        };
        let Some((t, v)) = head else {
            return Ok(Arc::new(MemTable::try_new(all, vec![vec![]]).ctx(name)?));
        };
        full(name, Arc::new(OverlayTable::open(&self.store, &self.catalog, t, Some(v), &[]).await?))
    }
}

#[async_trait]
impl SchemaProvider for Fg {
    fn table_names(&self) -> Vec<String> {
        let datasets = DATASETS.iter().map(|d| d.0.trim_start_matches("fg.").to_owned());
        TABLES.iter().map(|t| t.0.to_owned()).chain(datasets).collect()
    }

    async fn table(&self, name: &str) -> DfResult<Option<Arc<dyn TableProvider>>> {
        let external = |e: Error| DataFusionError::External(Box::new(e));
        if DATASETS.iter().any(|d| d.0.strip_prefix("fg.") == Some(name)) {
            return self.dataset(&format!("fg.{name}")).await.map(Some).map_err(external);
        }
        let Some(batch) =
            rows_as(&self.catalog, Some(&self.store), name, &self.session).await.map_err(external)?
        else {
            return Ok(None);
        };
        Ok(Some(Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]])?)))
    }

    fn table_exist(&self, name: &str) -> bool {
        self.table_names().iter().any(|n| n == name)
    }
}

#[cfg(test)]
#[path = "tests/system.rs"]
mod tests;
