//! Delta Lake tables: the data files of a version, from the newest checkpoint at or before
//! it plus the JSON commits after it (`_delta_log/`).

use std::collections::BTreeSet;

use arrow::array::{Array, AsArray, StructArray};
use datafusion_object_store::path::Path as ObjectPath;
use fg_core::Result;
use futures::TryStreamExt;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::Value;
use url::Url;

use super::{Resolved, ext_err, read_bytes, store_for};

fn log_version(file: &str) -> Option<(u64, bool)> {
    let name = file.rsplit('/').next()?;
    if let Some(v) = name.strip_suffix(".json") {
        return v.parse().ok().map(|v| (v, false));
    }
    let v = name.strip_suffix(".checkpoint.parquet")?;
    v.parse().ok().map(|v| (v, true))
}

fn child(base: &Url, rel: &str) -> Result<Url> {
    let mut b = base.clone();
    if !b.path().ends_with('/') {
        b.set_path(&format!("{}/", b.path()));
    }
    b.join(rel).map_err(ext_err)
}

/// Apply one action to the set of live files; reject what this reader cannot honor.
fn apply(action: &Value, files: &mut BTreeSet<String>) -> Result<()> {
    if let Some(add) = action.get("add") {
        if add.get("deletionVector").is_some_and(|d| !d.is_null()) {
            return Err(ext_err("delta: deletion vectors are not supported"));
        }
        if let Some(p) = add.get("path").and_then(Value::as_str) {
            files.insert(p.to_string());
        }
    }
    if let Some(p) = action
        .get("remove")
        .and_then(|r| r.get("path"))
        .and_then(Value::as_str)
    {
        files.remove(p);
    }
    if let Some(meta) = action.get("metaData") {
        let partitioned = meta
            .get("partitionColumns")
            .and_then(Value::as_array)
            .is_some_and(|c| !c.is_empty());
        if partitioned {
            return Err(ext_err("delta: partitioned tables are not supported"));
        }
        let mapping = meta
            .get("configuration")
            .and_then(|c| c.get("delta.columnMapping.mode"))
            .and_then(Value::as_str);
        if mapping.is_some_and(|m| m != "none") {
            return Err(ext_err("delta: column mapping is not supported"));
        }
    }
    Ok(())
}

fn checkpoint_files(data: Vec<u8>, files: &mut BTreeSet<String>) -> Result<()> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(data))
        .map_err(ext_err)?
        .build()
        .map_err(ext_err)?;
    for batch in reader {
        let batch = batch.map_err(ext_err)?;
        let Some(add) = batch.column_by_name("add") else {
            continue;
        };
        let add: &StructArray = add.as_struct();
        let paths = add
            .column_by_name("path")
            .ok_or_else(|| ext_err("delta checkpoint without add.path"))?
            .as_string::<i32>();
        let dv = add.column_by_name("deletionVector");
        for i in 0..add.len() {
            if add.is_null(i) || paths.is_null(i) {
                continue;
            }
            if dv.is_some_and(|d| d.is_valid(i)) {
                return Err(ext_err("delta: deletion vectors are not supported"));
            }
            files.insert(paths.value(i).to_string());
        }
    }
    Ok(())
}

pub async fn resolve(table: &Url, version: Option<u64>) -> Result<Resolved> {
    let log = child(table, "_delta_log/")?;
    let (store, prefix) = store_for(&log)?;
    let listed: Vec<ObjectPath> = store
        .list(Some(&prefix))
        .map_ok(|m| m.location)
        .try_collect()
        .await
        .map_err(|e| ext_err(format!("listing {log}: {e}")))?;
    let mut commits: Vec<u64> = Vec::new();
    let mut checkpoints: Vec<u64> = Vec::new();
    for p in &listed {
        match log_version(p.as_ref()) {
            Some((v, false)) => commits.push(v),
            Some((v, true)) => checkpoints.push(v),
            None => {}
        }
    }
    let latest = commits
        .iter()
        .max()
        .copied()
        .ok_or_else(|| ext_err(format!("{table} is not a Delta table")))?;
    let version = version.unwrap_or(latest);
    if version > latest {
        return Err(ext_err(format!(
            "delta table {table} has no version {version} (latest is {latest})"
        )));
    }
    let start = checkpoints.iter().filter(|c| **c <= version).max().copied();
    let mut files = BTreeSet::new();
    if let Some(c) = start {
        let data = read_bytes(&child(&log, &format!("{c:020}.checkpoint.parquet"))?).await?;
        checkpoint_files(data, &mut files)?;
    }
    let first = start.map(|c| c + 1).unwrap_or(0);
    for v in first..=version {
        if !commits.contains(&v) {
            return Err(ext_err(format!(
                "delta table {table}: commit {v} is missing (removed by log cleanup?)"
            )));
        }
        let data = read_bytes(&child(&log, &format!("{v:020}.json"))?).await?;
        for line in String::from_utf8_lossy(&data).lines() {
            if line.trim().is_empty() {
                continue;
            }
            let action: Value = serde_json::from_str(line).map_err(ext_err)?;
            apply(&action, &mut files)?;
        }
    }
    let files = files
        .iter()
        .map(|f| {
            let decoded = percent_decode(f);
            if decoded.contains("://") {
                Url::parse(&decoded).map_err(ext_err)
            } else {
                child(table, f)
            }
        })
        .collect::<Result<_>>()?;
    Ok(Resolved {
        snapshot: version,
        files,
    })
}

fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%'
            && i + 2 < b.len()
            && let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16)
        {
            out.push(v);
            i += 3;
            continue;
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_from_log_names() {
        assert_eq!(
            log_version("t/_delta_log/00000000000000000003.json"),
            Some((3, false))
        );
        assert_eq!(
            log_version("00000000000000000010.checkpoint.parquet"),
            Some((10, true))
        );
        assert_eq!(log_version("_last_checkpoint"), None);
    }

    #[test]
    fn add_and_remove() {
        let mut f = BTreeSet::new();
        apply(&serde_json::json!({"add": {"path": "a.parquet"}}), &mut f).unwrap();
        apply(&serde_json::json!({"add": {"path": "b.parquet"}}), &mut f).unwrap();
        apply(
            &serde_json::json!({"remove": {"path": "a.parquet"}}),
            &mut f,
        )
        .unwrap();
        assert_eq!(f.into_iter().collect::<Vec<_>>(), vec!["b.parquet"]);
        assert_eq!(percent_decode("x%20y.parquet"), "x y.parquet");
    }
}
