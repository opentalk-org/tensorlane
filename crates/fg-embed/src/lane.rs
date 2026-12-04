//! Shared `.lane` check, plan, run, preview, trace, and JSON-batch helpers for `fg` CLI and `fg-py`.

use crate::{Client, Config, Embed, unexpected};
use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use arrow_schema::SchemaRef;
use fg_logic::ir::{Name, Node, Target};
use fg_model::ids::{JobId, Key};
use fg_model::rpc::{Reply, Rpc, RunOptions, Submit, TableOptions};
use fg_model::{Error, Result};
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub use fg_lane::{CheckReport, Lowered, PlanEntry, PlanReport, PlanStatus};

/// Options controlling `.lane` execution (`fg run` and Python `.lane` runner).
#[derive(Clone, Debug, Default)]
pub struct LaneRunOpts {
    pub target: Option<String>,
    pub limit: Option<u64>,
    pub follow: bool,
    pub keep: Vec<String>,
    pub refresh: Vec<String>,
    pub tag: Option<String>,
    pub scratch: bool,
    pub replace: Vec<String>,
}

/// Split `file.lane::target` into `(file.lane, Some(target))` or `(file.lane, None)`.
pub fn split_target_spec(spec: &str) -> (PathBuf, Option<String>) {
    match spec.split_once("::") {
        Some((file, tgt)) if !tgt.is_empty() => (PathBuf::from(file), Some(tgt.to_owned())),
        _ => (PathBuf::from(spec), None),
    }
}

/// Load and statically check a `.lane` project file.
pub fn check_file(path: &Path, strict: bool) -> Result<CheckReport> {
    let resolved = fg_lane::load_project(path).map_err(|e| Error::Invalid(e.to_string()))?;
    fg_lane::check(&resolved, strict).map_err(format_diags)
}

/// Parse, resolve, and statically check an in-memory `.lane` source string against `base_dir`.
pub fn check_str(src: &str, base_dir: &Path, strict: bool) -> Result<CheckReport> {
    let file = fg_lane::parse(src).map_err(|e| Error::Invalid(e.to_string()))?;
    let mut resolved = fg_lane::resolve_file(file).map_err(|e| Error::Invalid(e.to_string()))?;
    resolved.entry = base_dir.join("<inline>.lane");
    fg_lane::check(&resolved, strict).map_err(format_diags)
}

/// Load, check, and lower a `.lane` project file into `Lowered`.
pub fn lower_file(path: &Path, strict: bool) -> Result<(CheckReport, Lowered)> {
    let resolved = fg_lane::load_project(path).map_err(|e| Error::Invalid(e.to_string()))?;
    let report = fg_lane::check(&resolved, strict).map_err(format_diags)?;
    let lowered = fg_lane::lower(&resolved, &report);
    Ok((report, lowered))
}

/// Compute a static cache-hit / stale / new plan against the store's `fg.ops` and `fg.recipes`.
pub async fn plan_file(client: &Client, path: &Path, target: Option<&str>) -> Result<PlanReport> {
    let (_, lowered) = lower_file(path, false)?;
    let ops_batches = client.sql("SELECT name, op_key FROM fg.ops WHERE current = true").await?;
    let rec_batches =
        client.sql("SELECT table_name, column, op_key FROM fg.recipes WHERE current = true").await?;

    let mut stored_ops = Vec::new();
    for b in &ops_batches {
        let (names, keys) = (b.column(0).as_string::<i32>(), b.column(1).as_string::<i32>());
        for i in 0..b.num_rows() {
            if !names.is_null(i)
                && !keys.is_null(i)
                && let Ok(k) = keys.value(i).parse::<Key>()
            {
                stored_ops.push((names.value(i).to_owned(), k));
            }
        }
    }
    let mut stored_recipes = Vec::new();
    for b in &rec_batches {
        let (tbls, cols, keys) =
            (b.column(0).as_string::<i32>(), b.column(1).as_string::<i32>(), b.column(2).as_string::<i32>());
        for i in 0..b.num_rows() {
            if !tbls.is_null(i)
                && !cols.is_null(i)
                && !keys.is_null(i)
                && let Ok(k) = keys.value(i).parse::<Key>()
            {
                stored_recipes.push((tbls.value(i).to_owned(), cols.value(i).to_owned(), k));
            }
        }
    }
    Ok(fg_lane::plan_diff(&lowered, target, &stored_ops, &stored_recipes))
}

/// Execute a `.lane` file against `client` (or a temporary scratch store when `opts.scratch` is set).
pub async fn run_file(client: &Client, path: &Path, opts: LaneRunOpts) -> Result<JobId> {
    if opts.scratch {
        return run_scratch(path, opts).await;
    }
    let (_, lowered) = lower_file(path, false)?;
    run_lowered(client, &lowered, &opts).await
}

/// Execute a `.lane` file inside a fresh temporary scratch store and wait for completion.
pub async fn run_scratch(path: &Path, opts: LaneRunOpts) -> Result<JobId> {
    let (_, lowered) = lower_file(path, false)?;
    let (_tmp, scratch) = open_scratch(lowered.project.as_deref()).await?;
    let job = run_lowered(&scratch, &lowered, &opts).await?;
    scratch.wait(&job).await?;
    Ok(job)
}

/// Run a target in scratch mode on `limit` rows (or specific `_id`s) and return rows and errors as JSON.
pub async fn preview(client: &Client, target_spec: &str, limit: usize, ids: Vec<String>) -> Result<Value> {
    let (path, target) = split_target_spec(target_spec);
    let (_, lowered) = lower_file(&path, false)?;
    let target_name = target
        .or_else(|| first_target_name(&lowered))
        .ok_or_else(|| Error::Invalid("preview requires a target (e.g. file.lane::table)".into()))?;
    let table_name = target_name.split('.').next().unwrap_or(&target_name).to_owned();

    let (_tmp, scratch) = open_scratch(lowered.project.as_deref()).await?;
    seed_scratch_roots(client, &scratch, &lowered, limit, &ids).await?;

    let opts = LaneRunOpts {
        target: Some(target_name.clone()),
        limit: ids.is_empty().then_some(limit as u64),
        scratch: true,
        ..Default::default()
    };
    let job = run_lowered(&scratch, &lowered, &opts).await?;
    let state = scratch.wait(&job).await?;

    let rows =
        query_json_or_empty(&scratch, &format!("SELECT * FROM {} LIMIT {limit}", quote_ident(&table_name)))
            .await?;
    let err_sql = format!(
        "SELECT job, op, call, attempts, error_type, message, traceback, time, _id \
         FROM fg.errors WHERE job = '{job}' ORDER BY time"
    );
    let errors = query_json_or_empty(&scratch, &err_sql).await?;
    Ok(json!({
        "job": job.to_string(),
        "state": format!("{state:?}").to_lowercase(),
        "target": target_name,
        "rows": rows,
        "errors": errors,
    }))
}

/// Trace a single row's provenance (`_id, _pos, _job, _parent, _call`), `fg.errors`, and `fg.logs`.
pub async fn trace_row(client: &Client, table: &str, row_id: &str) -> Result<Value> {
    let (q_table, esc_id) = (quote_ident(table), escape_sql(row_id));
    let full = format!("SELECT _id, _pos, _job, _parent, _call FROM {q_table} WHERE _id = '{esc_id}'");
    let basic = format!("SELECT _id, _pos, _job FROM {q_table} WHERE _id = '{esc_id}'");
    let star = format!("SELECT * FROM {q_table} WHERE _id = '{esc_id}'");

    let row_batches = match client.sql(&full).await {
        Ok(b) => b,
        Err(_) => match client.sql(&basic).await {
            Ok(b) => b,
            Err(_) => client.sql(&star).await?,
        },
    };
    let row = batches_to_json(&row_batches)?.into_iter().next().unwrap_or(Value::Null);
    let err_sql = format!(
        "SELECT job, op, call, attempts, error_type, message, traceback, time, _id \
         FROM fg.errors WHERE _id = '{esc_id}' ORDER BY time"
    );
    let errors = query_json_or_empty(client, &err_sql).await?;

    let mut jobs = BTreeSet::new();
    let push_job = |j: Option<&Value>, jobs: &mut BTreeSet<String>| {
        if let Some(s) = j.and_then(Value::as_str).filter(|s| !s.is_empty() && *s != "-") {
            jobs.insert(s.to_owned());
        }
    };
    push_job(row.get("_job"), &mut jobs);
    errors.iter().for_each(|e| push_job(e.get("job"), &mut jobs));
    let logs = if jobs.is_empty() {
        vec![]
    } else {
        let in_list = jobs.iter().map(|j| format!("'{}'", escape_sql(j))).collect::<Vec<_>>().join(", ");
        let sql = format!(
            "SELECT job, op, worker, time, stream, line FROM fg.logs WHERE job IN ({in_list}) ORDER BY time"
        );
        query_json_or_empty(client, &sql).await?
    };
    Ok(json!({ "table": table, "id": row_id, "row": row, "errors": errors, "logs": logs }))
}

/// Convert JSON text (object, array of objects, or JSON lines) into an Arrow `RecordBatch`.
pub fn json_to_batch(input: &str) -> Result<RecordBatch> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err(Error::Invalid("JSON input is empty".into()));
    }
    let values: Vec<Value> = match serde_json::from_str::<Value>(trimmed) {
        Ok(Value::Array(arr)) => arr,
        Ok(v @ Value::Object(_)) => vec![v],
        _ => trimmed
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).map_err(|e| Error::Invalid(format!("JSON line: {e}"))))
            .collect::<Result<Vec<Value>>>()?,
    };
    json_values_to_batch(&values)
}

/// Convert a non-empty slice of JSON values into an Arrow `RecordBatch`.
/// Primitive values are wrapped as `{"value": v}` (matching `.lane` literal root tables).
pub fn json_values_to_batch(values: &[Value]) -> Result<RecordBatch> {
    if values.is_empty() {
        return Err(Error::Invalid("JSON input has no rows".into()));
    }
    let mut ndjson = Vec::new();
    for v in values {
        let obj = match v {
            Value::Object(_) => v.clone(),
            other => Value::Object(Map::from_iter([("value".into(), other.clone())])),
        };
        serde_json::to_writer(&mut ndjson, &obj).map_err(|e| Error::Failed(format!("json encode: {e}")))?;
        ndjson.push(b'\n');
    }
    let (schema, _) = arrow_json::reader::infer_json_schema_from_seekable(Cursor::new(&ndjson), None)
        .map_err(|e| Error::Invalid(format!("infer JSON schema: {e}")))?;
    let schema: SchemaRef = Arc::new(schema);
    let reader = arrow_json::ReaderBuilder::new(schema.clone())
        .build(Cursor::new(&ndjson))
        .map_err(|e| Error::Invalid(format!("read JSON batch: {e}")))?;
    let batches: Vec<RecordBatch> = reader
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| Error::Invalid(format!("decode JSON batch: {e}")))?;
    arrow_select::concat::concat_batches(&schema, &batches).map_err(Into::into)
}

/// Convert Arrow `RecordBatch`es into JSON objects (preserving explicit nulls).
pub fn batches_to_json(batches: &[RecordBatch]) -> Result<Vec<Value>> {
    let mut buf = Vec::new();
    let mut writer = arrow_json::WriterBuilder::new()
        .with_explicit_nulls(true)
        .build::<_, arrow_json::writer::LineDelimited>(&mut buf);
    for b in batches {
        writer.write(b)?;
    }
    writer.finish()?;
    let text = String::from_utf8(buf).map_err(|e| Error::Failed(format!("json utf8: {e}")))?;
    text.lines()
        .filter(|l| !l.is_empty())
        .map(|l| serde_json::from_str(l).map_err(|e| Error::Failed(format!("json decode: {e}"))))
        .collect()
}

async fn run_lowered(client: &Client, lowered: &Lowered, opts: &LaneRunOpts) -> Result<JobId> {
    for tinit in &lowered.tables {
        let mut topts = tinit.options.clone();
        topts.create_only = !opts.replace.iter().any(|t| t == &tinit.name);
        if tinit.literal_rows.is_empty() {
            client.rpc(Rpc::Declare { table: tinit.name.clone(), options: topts }, vec![]).await?;
        } else {
            let batch = json_values_to_batch(&tinit.literal_rows)?;
            client.rpc(Rpc::Define { table: tinit.name.clone(), options: topts }, vec![batch]).await?;
        }
    }
    let ir_bytes = lowered.graph.encode();
    for (name, node) in &lowered.graph.nodes {
        if let (Name::Writer { table, source }, Node::Writer { column, .. }) = (name, node) {
            let rpc = Rpc::DefineWriter {
                table: table.clone(),
                source: source.clone(),
                column: column.clone(),
                options: TableOptions::default(),
                ir: ir_bytes.clone(),
            };
            client.rpc(rpc, vec![]).await?;
        } else if let (Name::View(v), Node::View { sql, params }) = (name, node)
            && !lowered.graph.targets.contains(&Target::Table(v.clone()))
        {
            let rpc = Rpc::DefineView {
                name: v.clone(),
                sql: sql.clone(),
                params: params.clone(),
                ir: Some(ir_bytes.clone()),
            };
            let _ = client.rpc(rpc, vec![]).await;
        }
    }
    let (mut graph, mut ropts) = (lowered.graph.clone(), RunOptions::default());
    if let Some(t) = &opts.target {
        if let Some(spec) = lowered.runs.get(t) {
            (graph.targets, ropts) = (spec.targets.clone(), spec.options.clone());
        } else if let Some((tbl, col)) = t.split_once('.') {
            graph.targets = [Target::Column { table: tbl.into(), column: col.into() }].into();
        } else if graph.nodes.contains_key(&Name::Value(t.clone())) {
            graph.targets = [Target::Value(t.clone())].into();
        } else {
            graph.targets = [Target::Table(t.clone())].into();
        }
    }
    if let Some(lim) = opts.limit {
        ropts.limit = Some(lim);
    }
    ropts.follow |= opts.follow;
    ropts.keep.extend(opts.keep.iter().cloned());
    ropts.refresh.extend(opts.refresh.iter().cloned());
    if let Some(tag) = &opts.tag {
        ropts.tag = Some(tag.clone());
    }
    let submit = Submit {
        ir: graph.encode(),
        options: ropts,
        workers: lowered.workers.clone(),
        meta: Default::default(),
    };
    match client.rpc(Rpc::Run(Box::new(submit)), vec![]).await?.0 {
        Reply::Job(job) => Ok(job),
        other => Err(unexpected(&other)),
    }
}

async fn open_scratch(project: Option<&str>) -> Result<(tempfile::TempDir, Embed)> {
    let dir = tempfile::tempdir().map_err(|e| Error::Failed(format!("scratch dir: {e}")))?;
    let store = dir.path().display().to_string();
    let embed = Embed::open(Config::at(&store).await?).await?;
    let proj = project.unwrap_or("scratch").to_owned();
    embed.rpc(Rpc::Open { project: proj, store: Some(store) }, vec![]).await?;
    Ok((dir, embed))
}

async fn seed_scratch_roots(
    prod: &Client,
    scratch: &Embed,
    lowered: &Lowered,
    limit: usize,
    ids: &[String],
) -> Result<()> {
    for tinit in &lowered.tables {
        if !tinit.literal_rows.is_empty() {
            continue;
        }
        let q = quote_ident(&tinit.name);
        let sql = if ids.is_empty() {
            format!("SELECT * FROM {q} LIMIT {limit}")
        } else {
            let list = ids.iter().map(|i| format!("'{}'", escape_sql(i))).collect::<Vec<_>>().join(", ");
            format!("SELECT * FROM {q} WHERE _id IN ({list})")
        };
        let rows = query_json_or_empty(prod, &sql).await?;
        if rows.is_empty() {
            continue;
        }
        let cleaned: Vec<Value> = rows
            .into_iter()
            .map(|mut v| {
                if let Some(m) = v.as_object_mut() {
                    if !m.contains_key("id")
                        && let Some(id) = m.get("_id").cloned()
                    {
                        m.insert("id".into(), id);
                    }
                    m.retain(|k, _| !k.starts_with('_'));
                }
                v
            })
            .collect();
        let batch = json_values_to_batch(&cleaned)?;
        let rpc = Rpc::Define { table: tinit.name.clone(), options: tinit.options.clone() };
        scratch.rpc(rpc, vec![batch]).await?;
    }
    Ok(())
}

async fn query_json_or_empty(client: &Client, sql: &str) -> Result<Vec<Value>> {
    client.sql(sql).await.map_or_else(|_| Ok(vec![]), |b| batches_to_json(&b))
}

fn first_target_name(lowered: &Lowered) -> Option<String> {
    lowered.graph.targets.iter().next().map(|t| match t {
        Target::Table(s) | Target::Value(s) => s.clone(),
        Target::Column { table, column } => format!("{table}.{column}"),
        Target::Writer { table, .. } => table.clone(),
    })
}

fn format_diags(diags: Vec<fg_lane::Diag>) -> Error {
    let lines: Vec<_> =
        diags.into_iter().map(|d| format!("{}..{}: {}", d.span.start, d.span.end, d.message)).collect();
    Error::Invalid(lines.join("\n"))
}

fn escape_sql(s: &str) -> String {
    s.replace('\'', "''")
}
fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

#[cfg(test)]
#[path = "tests/lane.rs"]
mod tests;
