//! JSON/Arrow conversion, `.tvar` loading, and `TableSeed` (inline, JSONL, Parquet) seeding for `.lane`.

use crate::Client;
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use fg_lane::{Lowered, TableSeed, TvarBindings};
use fg_model::ids::{Domain, Key};
use fg_model::rpc::Rpc;
use fg_model::{Error, Result};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub fn load_tvar_files(paths: &[PathBuf]) -> Result<TvarBindings> {
    let mut merged = TvarBindings::default();
    for path in paths {
        merged.merge(fg_lane::load_tvar_file(path).map_err(|e| Error::Invalid(e.to_string()))?);
    }
    Ok(merged)
}
pub fn json_to_batch(input: &str) -> Result<RecordBatch> {
    let t = input.trim();
    if t.is_empty() {
        return Err(Error::Invalid("JSON input is empty".into()));
    }
    let values: Vec<Value> = match serde_json::from_str::<Value>(t) {
        Ok(Value::Array(arr)) => arr,
        Ok(v @ Value::Object(_)) => vec![v],
        _ => t
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).map_err(|e| Error::Invalid(format!("JSON line: {e}"))))
            .collect::<Result<_>>()?,
    };
    json_values_to_batch(&values)
}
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
        .collect::<std::result::Result<_, _>>()
        .map_err(|e| Error::Invalid(format!("decode JSON batch: {e}")))?;
    arrow_select::concat::concat_batches(&schema, &batches).map_err(Into::into)
}
pub fn batches_to_json(batches: &[RecordBatch]) -> Result<Vec<Value>> {
    let mut buf = Vec::new();
    let mut w = arrow_json::WriterBuilder::new()
        .with_explicit_nulls(true)
        .build::<_, arrow_json::writer::LineDelimited>(&mut buf);
    for b in batches {
        w.write(b)?;
    }
    w.finish()?;
    String::from_utf8(buf)
        .map_err(|e| Error::Failed(format!("json utf8: {e}")))?
        .lines()
        .filter(|l| !l.is_empty())
        .map(|l| serde_json::from_str(l).map_err(|e| Error::Failed(format!("json decode: {e}"))))
        .collect()
}
pub fn load_seed_batches(seed: &TableSeed) -> Result<Vec<RecordBatch>> {
    match seed {
        TableSeed::Inline(rows) => {
            Ok(if rows.is_empty() { vec![] } else { vec![json_values_to_batch(rows)?] })
        }
        TableSeed::Jsonl(path) => read_jsonl_batches(path),
        TableSeed::Parquet(spec) => read_parquet_batches(Path::new(spec)),
        TableSeed::Store(ptr) => Err(Error::Invalid(format!("from_store({ptr:?}) is resolved at runtime"))),
    }
}
fn read_jsonl_batches(path: &Path) -> Result<Vec<RecordBatch>> {
    let text =
        std::fs::read_to_string(path).map_err(|e| Error::Invalid(format!("{}: {e}", path.display())))?;
    let vals: Vec<Value> = text
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).map_err(|e| Error::Invalid(format!("{}: {e}", path.display()))))
        .collect::<Result<_>>()?;
    Ok(if vals.is_empty() { vec![] } else { vec![json_values_to_batch(&vals)?] })
}
fn read_parquet_batches(path: &Path) -> Result<Vec<RecordBatch>> {
    let inv = |e: &dyn std::fmt::Display| Error::Invalid(format!("{}: {e}", path.display()));
    let file = File::open(path).map_err(|e| inv(&e))?;
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| inv(&e))?.build().map_err(|e| inv(&e))?;
    reader
        .filter_map(|b| match b {
            Ok(b) if b.num_rows() > 0 => Some(Ok(b)),
            Ok(_) => None,
            Err(e) => Some(Err(inv(&e))),
        })
        .collect()
}
pub use crate::lane_status::check_overwrite_guards;
fn prepare_inline_rows(rows: &[Value]) -> Vec<(String, Value)> {
    let (mut dups, mut out) = (BTreeMap::<String, usize>::new(), Vec::with_capacity(rows.len()));
    for v in rows {
        let mut obj = match v {
            Value::Object(m) => m.clone(),
            other => Map::from_iter([("value".into(), other.clone())]),
        };
        let pick = |k| obj.get(k).and_then(Value::as_str).filter(|s| !s.is_empty()).map(str::to_owned);
        let id = pick("_id").or_else(|| pick("id")).unwrap_or_else(|| {
            let base = format!(
                "lit_{}",
                Key::derive(Domain::Id, &[serde_json::to_string(&obj).unwrap_or_default().as_bytes()])
            );
            let c = dups.entry(base.clone()).or_insert(0);
            *c += 1;
            let gid = if *c == 1 { base } else { format!("{base}#{c}") };
            obj.insert("_id".into(), Value::String(gid.clone()));
            gid
        });
        out.push((id, Value::Object(obj)));
    }
    out
}
fn inline_row_matches(existing: &Map<String, Value>, desired: &Map<String, Value>) -> bool {
    desired.iter().filter(|(k, _)| k.as_str() != "_id").all(|(k, v)| existing.get(k) == Some(v))
}

async fn sync_inline_rows(
    client: &Client,
    table_name: &str,
    mut topts: fg_model::rpc::TableOptions,
    rows: &[Value],
    should_replace: bool,
) -> Result<()> {
    let prepared = prepare_inline_rows(rows);
    let quoted = format!("\"{}\"", table_name.replace('"', "\"\""));
    let existing =
        if should_replace { None } else { client.sql(&format!("SELECT * FROM {quoted}")).await.ok() };
    let Some(batches) = existing else {
        topts.create_only = false;
        let (rpc, bs) = if prepared.is_empty() {
            (Rpc::Append { source_id: table_name.into(), options: topts, replace: true }, vec![])
        } else {
            let vals: Vec<Value> = prepared.into_iter().map(|(_, v)| v).collect();
            (
                Rpc::Append { source_id: table_name.into(), options: topts, replace: true },
                vec![json_values_to_batch(&vals)?],
            )
        };
        client.rpc(rpc, bs).await?;
        return Ok(());
    };
    let mut by_id = BTreeMap::<String, Map<String, Value>>::new();
    for row in batches_to_json(&batches)? {
        if let Value::Object(m) = row
            && let Some(id) = m.get("_id").and_then(Value::as_str)
        {
            by_id.insert(id.to_owned(), m);
        }
    }
    let (mut desired, mut to_append, mut to_upsert) = (BTreeSet::new(), vec![], vec![]);
    for (id, val) in &prepared {
        desired.insert(id.clone());
        match by_id.get(id) {
            None => to_append.push(val.clone()),
            Some(prev) if matches!(val, Value::Object(d) if !inline_row_matches(prev, d)) => {
                to_upsert.push(val.clone())
            }
            _ => {}
        }
    }
    let to_delete: Vec<String> = by_id.keys().filter(|id| !desired.contains(*id)).cloned().collect();
    if !to_delete.is_empty() {
        client.rpc(Rpc::Delete { source_id: table_name.into(), ids: to_delete }, vec![]).await?;
    }
    if !to_append.is_empty()
        && client
            .rpc(
                Rpc::Append { source_id: table_name.into(), options: Default::default(), replace: false },
                vec![json_values_to_batch(&to_append)?],
            )
            .await
            .is_err()
    {
        topts.create_only = false;
        let vals: Vec<Value> = prepared.into_iter().map(|(_, v)| v).collect();
        client
            .rpc(
                Rpc::Append { source_id: table_name.into(), options: topts, replace: true },
                vec![json_values_to_batch(&vals)?],
            )
            .await?;
        return Ok(());
    }
    if !to_upsert.is_empty() {
        client
            .rpc(Rpc::Upsert { source_id: table_name.into() }, vec![json_values_to_batch(&to_upsert)?])
            .await?;
    }
    Ok(())
}

/// Zero-copy external Parquet sync: probes only Parquet footers + ETags, diffs against live
/// catalog files, and registers only added/retired shard metadata with 0 bytes copied into Lance.
async fn sync_external_parquet(
    client: &Client,
    table_name: &str,
    spec: &str,
    should_replace: bool,
) -> Result<bool> {
    let Some(cat) = client.catalog() else { return Ok(false) };
    let shards = fg_store::ext_parquet::probe_source(spec).await?;
    let tid = match cat.table_id(table_name).await? {
        Some(t) => t,
        None => cat.create_table(table_name).await?,
    };
    let head = cat.head(tid).await?;
    let existing = if let Some(h) = head { cat.files(tid, h).await? } else { vec![] };
    let (mut keep_by_key, mut live_ext) = (BTreeMap::new(), Vec::new());
    for f in existing {
        if f.id == f.fragment
            && f.retired.is_none()
            && let Some(meta) = fg_store::ext_parquet::parse_ext(&f)
        {
            live_ext.push(f.clone());
            if !should_replace {
                keep_by_key.insert((meta.uri, meta.etag), f);
            }
        }
    }
    let to = head.unwrap_or(0) + 1;
    let (mut kept, mut to_add, mut total_rows) = (BTreeSet::new(), Vec::new(), 0u64);
    for (meta, rows, size) in shards {
        total_rows += rows;
        if let Some(prev) = keep_by_key.get(&(meta.uri.clone(), meta.etag.clone())) {
            kept.insert(prev.id);
        } else {
            to_add.push((meta, rows, size));
        }
    }
    let mut files = Vec::with_capacity(to_add.len());
    if !to_add.is_empty() {
        let ids = cat.reserve_many(&[("files".into(), to_add.len() as u64)]).await?;
        for (raw_id, (meta, rows, size)) in ids[0].clone().zip(to_add) {
            let fid = fg_model::ids::FileId(raw_id);
            let span = serde_json::to_string(&(
                fg_model::ids::Pos(vec![fid.0 as i64, 0]),
                fg_model::ids::Pos(vec![fid.0 as i64, rows.saturating_sub(1) as i64]),
            ))
            .unwrap_or_default();
            files.push(fg_model::record::File {
                table_id: tid,
                id: fid,
                fragment: fid,
                column_name: None,
                op_key: None,
                value_type: None,
                version: to,
                rows,
                tail_start: 0,
                tail_end: 0,
                size,
                retired: None,
                extra: fg_store::ext_parquet::encode_ext(&meta),
                span,
            });
        }
    }
    let mut retired_files = Vec::new();
    for mut f in live_ext {
        if !kept.contains(&f.id) {
            f.retired = Some(to as i64);
            retired_files.push(f);
        }
    }
    if files.is_empty() && retired_files.is_empty() && head.is_some() {
        return Ok(true);
    }
    let round_id = cat.reserve_many(&[("rounds".into(), 1)]).await?[0].start;
    let now = std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default().as_millis() as i64;
    if let Some(store) = client.store() {
        let src_id = cat.source_id(tid);
        let upserts: Vec<_> = files
            .iter()
            .map(|f| {
                let gh = f.group_hash().unwrap_or_else(|| {
                    fg_model::ids::Key::derive(
                        fg_model::ids::Domain::Group,
                        &[src_id.as_bytes(), &f.id.0.to_le_bytes()],
                    )
                });
                (f.id.0, gh, f.extra.clone(), f.rows)
            })
            .collect();
        let retired: Vec<u64> = retired_files.iter().map(|rf| rf.id.0).collect();
        cat.ve().sync_ext_parquet_sources(store, &src_id, upserts, retired, now).await?;
    }
    files.extend(retired_files);
    cat.put(&files).await?;
    let ver = fg_model::record::Version {
        table_id: tid,
        version: to,
        job: None,
        committed: fg_model::record::Time(now),
        rows: total_rows,
        lance: 0,
        kind: fg_model::record::VersionKind::Edit,
        round: Some(round_id as i64),
    };
    cat.put(&[ver]).await?;
    cat.put(&[fg_model::record::Head { table_id: tid, version: to, lance: 0 }]).await?;
    Ok(true)
}

/// Declare and seed root tables from `lowered.tables` and `lowered.seeds`.
pub(crate) async fn seed_tables(
    client: &Client,
    lowered: &Lowered,
    replace: &[String],
    existing: &BTreeSet<String>,
) -> Result<()> {
    let replace_set: BTreeSet<String> = replace
        .iter()
        .flat_map(|n| [n.clone(), lowered.table_names.get(n).cloned().unwrap_or_else(|| n.clone())])
        .collect();
    for tinit in &lowered.tables {
        if lowered.seeds.contains_key(&tinit.name) {
            continue;
        }
        let should_replace = replace_set.contains(&tinit.name);
        if tinit.literal_rows.is_empty() {
            if !should_replace && existing.contains(&tinit.name) {
                continue;
            }
            let mut topts = tinit.options.clone();
            topts.create_only = !should_replace;
            client
                .rpc(Rpc::Append { source_id: tinit.name.clone(), options: topts, replace: false }, vec![])
                .await?;
        } else {
            sync_inline_rows(client, &tinit.name, tinit.options.clone(), &tinit.literal_rows, should_replace)
                .await?;
        }
    }
    for (name, seed) in &lowered.seeds {
        let mut topts =
            lowered.tables.iter().find(|t| &t.name == name).map(|t| t.options.clone()).unwrap_or_default();
        let rep = replace_set.contains(name);
        match seed {
            TableSeed::Inline(rows) => {
                sync_inline_rows(client, name, topts, rows, rep).await?;
                continue;
            }
            TableSeed::Parquet(spec) if sync_external_parquet(client, name, spec, rep).await? => continue,
            TableSeed::Store(ptr) => {
                let target = ptr.trim();
                if target.is_empty() {
                    return Err(Error::Invalid(format!("from_store(...) pointer for `{name}` is empty")));
                }
                if !existing.contains(target) {
                    topts.create_only = true;
                    let rpc =
                        Rpc::Append { source_id: target.into(), options: topts.clone(), replace: false };
                    let _ = client.rpc(rpc, vec![]).await;
                }
                continue;
            }
            _ => {}
        }
        if !rep && existing.contains(name) {
            continue;
        }
        topts.create_only = !rep;
        let batches = load_seed_batches(seed)?;
        if batches.is_empty() {
            client.rpc(Rpc::Append { source_id: name.clone(), options: topts, replace: rep }, vec![]).await?;
        } else if let Err(e) =
            client.rpc(Rpc::Append { source_id: name.clone(), options: topts, replace: rep }, batches).await
            && (rep || !e.to_string().contains("already exists"))
        {
            return Err(e);
        }
    }
    Ok(())
}
