//! Plain Parquet datasets (a file or a directory of files). They have no snapshots of their
//! own, so the snapshot id is a hash of the file listing (see the module docs).

use datafusion_object_store::ObjectStoreExt;
use fg_core::Result;
use futures::TryStreamExt;
use url::Url;

use super::{Resolved, ext_err, store_for};

pub async fn resolve(location: &Url, snapshot: Option<u64>) -> Result<Resolved> {
    let (store, path) = store_for(location)?;
    let mut entries: Vec<(String, u64, i64)> = Vec::new();
    match store.head(&path).await {
        Ok(meta) if !location.path().ends_with('/') => entries.push((
            meta.location.to_string(),
            meta.size,
            meta.last_modified.timestamp_nanos_opt().unwrap_or_default(),
        )),
        _ => {
            let listed: Vec<datafusion_object_store::ObjectMeta> = store
                .list(Some(&path))
                .try_collect()
                .await
                .map_err(|e| ext_err(format!("listing {location}: {e}")))?;
            for m in listed {
                if m.location.as_ref().ends_with(".parquet") {
                    entries.push((
                        m.location.to_string(),
                        m.size,
                        m.last_modified.timestamp_nanos_opt().unwrap_or_default(),
                    ));
                }
            }
        }
    }
    if entries.is_empty() {
        return Err(ext_err(format!("no Parquet files at {location}")));
    }
    entries.sort();
    let current = listing_id(&entries);
    if let Some(s) = snapshot
        && s != current
    {
        return Err(ext_err(format!(
            "parquet dataset {location} changed since snapshot {s}: its current snapshot is {current}"
        )));
    }
    let mut files = Vec::with_capacity(entries.len());
    for (p, _, _) in &entries {
        let mut u = location.clone();
        u.set_path(&format!("/{p}"));
        files.push(u);
    }
    Ok(Resolved {
        snapshot: current,
        files,
    })
}

fn listing_id(entries: &[(String, u64, i64)]) -> u64 {
    let mut h = blake3::Hasher::new();
    for (p, size, modified) in entries {
        h.update(p.as_bytes());
        h.update(&[0]);
        h.update(&size.to_le_bytes());
        h.update(&modified.to_le_bytes());
    }
    u64::from_le_bytes(h.finalize().as_bytes()[..8].try_into().unwrap())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listing_id_changes_with_any_file() {
        let a = vec![("d/a.parquet".to_string(), 10, 1)];
        let b = vec![("d/a.parquet".to_string(), 11, 1)];
        assert_ne!(listing_id(&a), listing_id(&b));
        assert_eq!(listing_id(&a), listing_id(&a.clone()));
    }
}
