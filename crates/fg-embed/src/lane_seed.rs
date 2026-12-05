//! JSON/Arrow conversion, `.tvar` loading, and `TableSeed` (inline, JSONL, Parquet) seeding for `.lane`.

use crate::Client;
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use fg_lane::{Lowered, TableSeed, TvarBindings};
use fg_logic::ir::Name;
use fg_model::record::TableKind;
use fg_model::rpc::Rpc;
use fg_model::{Error, Result};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Load and merge zero or more `.tvar` files in order (later files override earlier ones).
pub fn load_tvar_files(paths: &[PathBuf]) -> Result<TvarBindings> {
    let mut merged = TvarBindings::default();
    for path in paths {
        let vars = fg_lane::load_tvar_file(path).map_err(|e| Error::Invalid(e.to_string()))?;
        merged.merge(vars);
    }
    Ok(merged)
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

/// Read Arrow `RecordBatch`es for a `TableSeed` (`Inline`, `Jsonl`, or `Parquet`).
pub fn load_seed_batches(seed: &TableSeed) -> Result<Vec<RecordBatch>> {
    match seed {
        TableSeed::Inline(rows) => {
            if rows.is_empty() {
                Ok(vec![])
            } else {
                Ok(vec![json_values_to_batch(rows)?])
            }
        }
        TableSeed::Jsonl(path) => read_jsonl_batches(path),
        TableSeed::Parquet(path) => read_parquet_batches(path),
    }
}

fn read_jsonl_batches(path: &Path) -> Result<Vec<RecordBatch>> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| Error::Invalid(format!("read JSONL seed {}: {e}", path.display())))?;
    let values: Vec<Value> = text
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| {
            serde_json::from_str(l)
                .map_err(|e| Error::Invalid(format!("parse JSONL seed {}: {e}", path.display())))
        })
        .collect::<Result<_>>()?;
    if values.is_empty() {
        return Ok(vec![]);
    }
    Ok(vec![json_values_to_batch(&values)?])
}

fn read_parquet_batches(path: &Path) -> Result<Vec<RecordBatch>> {
    let file =
        File::open(path).map_err(|e| Error::Invalid(format!("open Parquet seed {}: {e}", path.display())))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| Error::Invalid(format!("read Parquet seed {}: {e}", path.display())))?;
    let reader = builder
        .build()
        .map_err(|e| Error::Invalid(format!("build Parquet reader {}: {e}", path.display())))?;
    let mut batches = Vec::new();
    for batch in reader {
        let batch =
            batch.map_err(|e| Error::Invalid(format!("decode Parquet seed {}: {e}", path.display())))?;
        if batch.num_rows() > 0 {
            batches.push(batch);
        }
    }
    Ok(batches)
}

/// Guard #3: refuse incompatible overwrites (e.g. root table vs derived/view, or incompatible root schema)
/// unless the table is explicitly listed in `replace` or `refresh`.
pub async fn check_overwrite_guards(
    client: &Client,
    lowered: &Lowered,
    replace: &[String],
    refresh: &[String],
) -> Result<()> {
    let Some(cat) = client.catalog() else { return Ok(()) };
    let existing: BTreeMap<String, TableKind> =
        cat.tables().await?.into_iter().map(|t| (t.name, t.kind)).collect();
    let allowed: BTreeSet<String> = replace
        .iter()
        .chain(refresh.iter())
        .flat_map(|n| [n.clone(), lowered.table_names.get(n).cloned().unwrap_or_else(|| n.clone())])
        .collect();

    let mut code_kinds: BTreeMap<&str, &str> = BTreeMap::new();
    for t in &lowered.tables {
        code_kinds.insert(t.name.as_str(), "root");
    }
    for name in lowered.graph.nodes.keys() {
        match name {
            Name::View(v) if !v.starts_with('_') => {
                code_kinds.entry(v.as_str()).or_insert("view");
            }
            Name::Rows(r) if !r.starts_with('_') => {
                code_kinds.entry(r.as_str()).or_insert("derived");
            }
            Name::Writer { table, .. } if !table.starts_with('_') => {
                code_kinds.entry(table.as_str()).or_insert("derived");
            }
            _ => {}
        }
    }

    for (name, code_kind) in code_kinds {
        if allowed.contains(name) {
            continue;
        }
        let Some(&store_kind) = existing.get(name) else { continue };
        let store_label = match store_kind {
            TableKind::Editable => "root",
            TableKind::Op => "derived",
            TableKind::View => "view",
            TableKind::System => "system",
        };
        if store_label != code_kind {
            return Err(Error::Invalid(format!(
                "refusing to overwrite '{name}': store has {store_label} table, code defines {code_kind} \
                 (rename, run 'fg mv', or pass --refresh/--replace)"
            )));
        }
    }
    Ok(())
}

/// Return the primary table name for a resolved target spec (used by `preview`).
pub(crate) fn first_resolved_table(lowered: &Lowered, spec: &str) -> String {
    let pick = |t: &fg_logic::ir::Target| match t {
        fg_logic::ir::Target::Table(s) | fg_logic::ir::Target::Value(s) | fg_logic::ir::Target::Writer { table: s, .. } => s.clone(),
        fg_logic::ir::Target::Column { table, .. } => table.clone(),
    };
    match fg_lane::resolve_target(lowered, spec) {
        fg_lane::ResolvedTarget::Targets(ts) => ts.iter().next().map(pick).unwrap_or_else(|| spec.to_owned()),
        fg_lane::ResolvedTarget::Run(r) => lowered.runs[&r].targets.iter().next().map(pick).unwrap_or_else(|| spec.to_owned()),
    }
}

/// Declare and seed root tables from `lowered.tables` and `lowered.seeds`.
pub(crate) async fn seed_tables(client: &Client, lowered: &Lowered, replace: &[String]) -> Result<()> {
    let replace_set: BTreeSet<String> = replace
        .iter()
        .flat_map(|n| [n.clone(), lowered.table_names.get(n).cloned().unwrap_or_else(|| n.clone())])
        .collect();
    for tinit in &lowered.tables {
        if lowered.seeds.contains_key(&tinit.name) {
            continue;
        }
        let mut topts = tinit.options.clone();
        topts.create_only = !replace_set.contains(&tinit.name);
        if tinit.literal_rows.is_empty() {
            client.rpc(Rpc::Declare { table: tinit.name.clone(), options: topts }, vec![]).await?;
        } else {
            let batch = json_values_to_batch(&tinit.literal_rows)?;
            client.rpc(Rpc::Define { table: tinit.name.clone(), options: topts }, vec![batch]).await?;
        }
    }
    for (table_name, seed) in &lowered.seeds {
        let mut topts = lowered
            .tables
            .iter()
            .find(|t| &t.name == table_name)
            .map(|t| t.options.clone())
            .unwrap_or_default();
        let should_replace = replace_set.contains(table_name);
        topts.create_only = !should_replace;
        let batches = load_seed_batches(seed)?;
        if batches.is_empty() {
            client.rpc(Rpc::Declare { table: table_name.clone(), options: topts }, vec![]).await?;
        } else if let Err(e) =
            client.rpc(Rpc::Define { table: table_name.clone(), options: topts }, batches).await
            && (should_replace || !e.to_string().contains("already exists"))
        {
            return Err(e);
        }
    }
    Ok(())
}
