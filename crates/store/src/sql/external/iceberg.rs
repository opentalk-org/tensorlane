//! Iceberg tables: metadata JSON → the snapshot's manifest list → manifests → live data
//! files. Tables with delete files are rejected rather than read wrong.

use fg_core::Result;
use futures::TryStreamExt;
use serde_json::Value;
use url::Url;

use super::avro::read_container;
use super::{Resolved, ext_err, location_url, read_bytes, store_for};

/// Where the current metadata JSON of a table named `name` lives.
async fn metadata_location(name: &str) -> Result<Url> {
    if name.contains('/') || name.contains("://") {
        return latest_metadata(&location_url(name)?).await;
    }
    let (namespace, table) = name.rsplit_once('.').ok_or_else(|| {
        ext_err(format!(
            "iceberg.{name}: expected iceberg.<namespace>.<table>"
        ))
    })?;
    if let Ok(catalog) = std::env::var("FG_ICEBERG_CATALOG") {
        return from_sql_catalog(&catalog, namespace, table).await;
    }
    if let Ok(wh) = std::env::var("FG_ICEBERG_WAREHOUSE") {
        let base = location_url(&wh)?;
        let mut last_err = None;
        for dir in [
            format!("{namespace}.db/{table}"),
            format!("{}/{table}", namespace.replace('.', "/")),
        ] {
            let mut b = base.clone();
            if !b.path().ends_with('/') {
                b.set_path(&format!("{}/", b.path()));
            }
            match latest_metadata(&b.join(&dir).map_err(ext_err)?).await {
                Ok(u) => return Ok(u),
                Err(e) => last_err = Some(e),
            }
        }
        return Err(last_err.unwrap());
    }
    Err(ext_err(format!(
        "iceberg.{name}: set FG_ICEBERG_CATALOG (a pyiceberg SQL catalog, sqlite:///<path>) \
         or FG_ICEBERG_WAREHOUSE, or name the table by location: iceberg.\"<path>\""
    )))
}

async fn from_sql_catalog(url: &str, namespace: &str, table: &str) -> Result<Url> {
    use sqlx::Row;
    let opts: sqlx::sqlite::SqliteConnectOptions = url
        .parse::<sqlx::sqlite::SqliteConnectOptions>()
        .map_err(ext_err)?
        .read_only(true);
    let mut conn = sqlx::ConnectOptions::connect(&opts)
        .await
        .map_err(|e| ext_err(format!("iceberg catalog {url}: {e}")))?;
    let row = sqlx::query(
        "SELECT metadata_location FROM iceberg_tables WHERE table_namespace = ? AND table_name = ?",
    )
    .bind(namespace)
    .bind(table)
    .fetch_optional(&mut conn)
    .await
    .map_err(|e| ext_err(format!("iceberg catalog {url}: {e}")))?
    .ok_or_else(|| {
        ext_err(format!(
            "iceberg catalog {url} has no table {namespace}.{table}"
        ))
    })?;
    let loc: String = row.try_get(0).map_err(ext_err)?;
    location_url(&loc)
}

/// The newest `metadata/*.metadata.json` of a table directory.
async fn latest_metadata(table: &Url) -> Result<Url> {
    let mut dir = table.clone();
    if !dir.path().ends_with('/') {
        dir.set_path(&format!("{}/", dir.path()));
    }
    let meta_dir = dir.join("metadata/").map_err(ext_err)?;
    let (store, prefix) = store_for(&meta_dir)?;
    let listed: Vec<String> = store
        .list(Some(&prefix))
        .map_ok(|m| m.location.to_string())
        .try_collect()
        .await
        .map_err(|e| ext_err(format!("listing {meta_dir}: {e}")))?;
    let version = |p: &str| -> Option<u64> {
        let name = p.rsplit('/').next()?.strip_suffix(".metadata.json")?;
        let digits = name.strip_prefix('v').unwrap_or(name);
        digits.split('-').next()?.parse().ok()
    };
    let newest = listed
        .iter()
        .filter_map(|p| version(p).map(|v| (v, p)))
        .max()
        .ok_or_else(|| ext_err(format!("{table} is not an Iceberg table (no metadata)")))?;
    let mut u = meta_dir.clone();
    u.set_path(&format!("/{}", newest.1));
    Ok(u)
}

pub async fn resolve(name: &str, snapshot: Option<u64>) -> Result<Resolved> {
    let meta_url = metadata_location(name).await?;
    let meta: Value = serde_json::from_slice(&read_bytes(&meta_url).await?).map_err(ext_err)?;
    let id = match snapshot {
        Some(s) => s,
        None => match meta.get("current-snapshot-id").and_then(Value::as_i64) {
            Some(s) if s >= 0 => s as u64,
            _ => {
                return Ok(Resolved {
                    snapshot: 0,
                    files: vec![],
                });
            }
        },
    };
    let snapshots = meta
        .get("snapshots")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let snap = snapshots
        .iter()
        .find(|s| s.get("snapshot-id").and_then(Value::as_u64) == Some(id))
        .ok_or_else(|| {
            let known: Vec<String> = snapshots
                .iter()
                .filter_map(|s| s.get("snapshot-id").map(|v| v.to_string()))
                .collect();
            ext_err(format!(
                "iceberg.{name} has no snapshot {id} (snapshots: {})",
                known.join(", ")
            ))
        })?;
    let list_url = snap
        .get("manifest-list")
        .and_then(Value::as_str)
        .ok_or_else(|| ext_err("iceberg: v1 tables without a manifest list are not supported"))?;
    let manifests = read_container(&read_bytes(&location_url(list_url)?).await?)?;
    let mut files = Vec::new();
    for m in manifests {
        if m.get("content").and_then(Value::as_i64).unwrap_or(0) != 0 {
            return Err(ext_err(format!(
                "iceberg.{name}: tables with delete files are not supported"
            )));
        }
        let path = m
            .get("manifest_path")
            .and_then(Value::as_str)
            .ok_or_else(|| ext_err("iceberg manifest list entry without manifest_path"))?;
        for e in read_container(&read_bytes(&location_url(path)?).await?)? {
            if e.get("status").and_then(Value::as_i64) == Some(2) {
                continue;
            }
            let df = e
                .get("data_file")
                .ok_or_else(|| ext_err("iceberg manifest entry without data_file"))?;
            if df.get("content").and_then(Value::as_i64).unwrap_or(0) != 0 {
                return Err(ext_err(format!(
                    "iceberg.{name}: tables with delete files are not supported"
                )));
            }
            let format = df
                .get("file_format")
                .and_then(Value::as_str)
                .unwrap_or("PARQUET");
            if !format.eq_ignore_ascii_case("parquet") {
                return Err(ext_err(format!(
                    "iceberg.{name}: {format} data files are not supported"
                )));
            }
            let p = df
                .get("file_path")
                .and_then(Value::as_str)
                .ok_or_else(|| ext_err("iceberg data file without file_path"))?;
            files.push(location_url(p)?);
        }
    }
    Ok(Resolved {
        snapshot: id,
        files,
    })
}
