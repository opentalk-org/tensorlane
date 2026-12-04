//! JSON/Arrow conversion, `.tvar` loading, and `TableSeed` (inline, JSONL, Parquet) seeding for `.lane`.

use crate::Client;
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use fg_lane::{Lowered, TableSeed, TvarBindings};
use fg_model::rpc::Rpc;
use fg_model::{Error, Result};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{Map, Value};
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

/// Declare and seed root tables from `lowered.tables` and `lowered.seeds`.
pub(crate) async fn seed_tables(client: &Client, lowered: &Lowered, replace: &[String]) -> Result<()> {
    for tinit in &lowered.tables {
        if lowered.seeds.contains_key(&tinit.name) {
            continue;
        }
        let mut topts = tinit.options.clone();
        topts.create_only = !replace.iter().any(|t| t == &tinit.name);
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
        let should_replace = replace.iter().any(|t| t == table_name);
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
