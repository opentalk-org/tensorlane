//! Retention and `fg gc` (design §4 "Controlling what is stored", §8 "Retention").
//!
//! A job is kept while it runs, when it is pinned, or when it finished within the retention
//! window. GC keeps the latest version of every table, the versions kept jobs read or wrote
//! (their Lance tags), and the input versions that kept versions of reference views name.
//! It removes every other version, compacts, drops the data of removed recipes, and erases
//! cache entries and blobs nothing kept refers to. Job, call, error and log records are
//! never removed; reading a removed version is `VersionGone`.

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;
use std::time::Duration;

use crate::keyset::{KEYSET_CAP, KeySet, missing_from};
use arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use arrow::datatypes::{DataType, Field};
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::col;
use datafusion::prelude::{DataFrame, SessionConfig, SessionContext};
use fg_catalog::{Catalog, now_micros};
use fg_core::{Error, Key, Result};
use fg_tables::{
    FRAGMENT_ROWS, KEY_COLUMN, RefTarget, Tables, internal_key_column, internal_recipe_column,
    parse_ref_tag,
};
use futures::TryStreamExt;
use lance::Dataset;
use lance::datafusion::LanceTableProvider;
use lance::dataset::cleanup::CleanupPolicyBuilder;
use lance::dataset::optimize::{CompactionOptions, compact_files};

use crate::store::CACHE_KEY;

/// Memory the anti-join of cache keys may use before it spills to disk.
const GC_MEMORY: usize = 256 << 20;
const DELETE_CHUNK: usize = 1000;

/// What one GC run removed.
#[derive(Debug, Default)]
pub struct GcReport {
    pub jobs_collected: Vec<String>,
    pub versions_removed: u64,
    pub bytes_removed: u64,
    pub columns_dropped: Vec<String>,
    pub cache_entries_removed: u64,
    pub blobs_removed: u64,
}

/// `"0"`, `"90"` (seconds), `"30s"`, `"15m"`, `"2h"`, `"7d"`.
pub fn parse_retention(s: &str) -> Result<Duration> {
    let s = s.trim();
    let (num, unit) = s.split_at(s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len()));
    let n: u64 = num.parse().map_err(|_| {
        Error::Definition(format!(
            "retention {s:?}: expected e.g. 0, 30s, 15m, 2h, 7d"
        ))
    })?;
    let secs = match unit {
        "" | "s" => n,
        "m" => n * 60,
        "h" => n * 3600,
        "d" => n * 86_400,
        _ => {
            return Err(Error::Definition(format!(
                "retention {s:?}: unknown unit {unit:?}"
            )));
        }
    };
    Ok(Duration::from_secs(secs))
}

/// The default retention window: 7 days.
pub const DEFAULT_RETENTION: Duration = Duration::from_secs(7 * 86_400);

fn lerr(e: lance::Error) -> Error {
    Error::storage(e)
}

struct Jobs {
    kept: HashSet<String>,
    dropped: HashSet<String>,
    /// Blobs written after this time (µs) may belong to a job still committing.
    blob_cutoff: i64,
}

async fn classify_jobs(catalog: &Catalog, cutoff: i64) -> Result<Jobs> {
    let mut jobs = Jobs {
        kept: HashSet::new(),
        dropped: HashSet::new(),
        blob_cutoff: cutoff,
    };
    for j in catalog.jobs().await? {
        let active = matches!(j.status.as_str(), "queued" | "running");
        if active {
            jobs.blob_cutoff = jobs.blob_cutoff.min(j.submitted);
        }
        let ended = j.finished.unwrap_or(j.submitted);
        if active || j.pinned || ended >= cutoff {
            jobs.kept.insert(j.id);
        } else if !catalog.is_collected(&j.id).await? {
            jobs.dropped.insert(j.id);
        }
    }
    Ok(jobs)
}

/// The job a tag belongs to: a job id, or the job of a call id.
async fn tag_job(catalog: &Catalog, tag: &str) -> Result<Option<String>> {
    if tag.starts_with("job-") {
        return Ok(Some(tag.to_string()));
    }
    if tag.starts_with("call-") {
        return Ok(catalog.call(tag).await?.map(|c| c.job));
    }
    Ok(None)
}

/// Apply retention now.
pub async fn collect(tables: &Tables, catalog: &Catalog, retention: Duration) -> Result<GcReport> {
    let now = now_micros();
    let cutoff = now - retention.as_micros() as i64;
    let jobs = classify_jobs(catalog, cutoff).await?;
    let mut report = GcReport::default();

    let deleted_recipes: Vec<(String, String)> = catalog
        .current_recipes()
        .await?
        .into_iter()
        .filter(|r| r.version.starts_with("deleted-"))
        .map(|r| (r.table_name, r.column))
        .collect();

    let mut names: Vec<String> = catalog
        .tables()
        .await?
        .into_iter()
        .map(|t| t.name)
        .collect();
    names.extend(
        catalog
            .ops()
            .await?
            .into_iter()
            .map(|o| format!("cache:{}", o.name))
            .collect::<BTreeSet<_>>(),
    );
    // Views kept as position references go first: the input versions their kept versions
    // name stay (their `fgref.` tags).
    let mut refs_first = Vec::new();
    for name in names {
        let is_refs = match tables.latest(&name).await? {
            Some(ds) => RefTarget::of(&ds).is_some(),
            None => false,
        };
        refs_first.push((!is_refs, name));
    }
    refs_first.sort_by_key(|(rows, _)| *rows);
    let names: Vec<String> = refs_first.into_iter().map(|(_, n)| n).collect();
    // (input, version) that kept reference views name.
    let mut kept_ref_versions: HashSet<(String, u64)> = HashSet::new();
    // Each kept version (project tables and caches), for the reference scans below.
    let mut kept_versions: Vec<Dataset> = Vec::new();
    let mut kept_tables: Vec<Dataset> = Vec::new();
    let mut caches: Vec<(String, Dataset)> = Vec::new();
    for name in &names {
        let Some(mut ds) = tables.latest(name).await? else {
            continue;
        };
        let drop: Vec<String> = deleted_recipes
            .iter()
            .filter(|(t, _)| t == name)
            .flat_map(|(_, c)| [c.clone(), internal_key_column(c), internal_recipe_column(c)])
            .filter(|c| ds.schema().field(c).is_some())
            .collect();
        if !drop.is_empty() {
            let refs: Vec<&str> = drop.iter().map(String::as_str).collect();
            ds.drop_columns(&refs).await.map_err(lerr)?;
            report
                .columns_dropped
                .extend(drop.iter().map(|c| format!("{name}.{c}")));
        }
        let tags = ds.tags().list().await.map_err(lerr)?;
        let latest = ds.version().version;
        let mut kept_tags = Vec::new();
        for (tag, contents) in tags {
            if parse_ref_tag(&tag).is_some() {
                match kept_ref_versions.contains(&(name.clone(), contents.version)) {
                    true => kept_tags.push(contents.version),
                    false => ds.tags().delete(&tag).await.map_err(lerr)?,
                }
                continue;
            }
            match tag_job(catalog, &tag).await? {
                // The latest version stays, and so does every job's name for it.
                Some(job) if jobs.dropped.contains(&job) && contents.version != latest => {
                    ds.tags().delete(&tag).await.map_err(lerr)?;
                }
                Some(_) => kept_tags.push(contents.version),
                // Internal markers (e.g. which literal rows were synced) move to the latest
                // version instead of keeping an old one alive.
                None if contents.version != latest => {
                    ds.tags().update(&tag, latest).await.map_err(lerr)?;
                }
                None => {}
            }
        }
        // Fragments with any deleted row are rewritten, so deleted values leave the store.
        let options = CompactionOptions {
            target_rows_per_fragment: FRAGMENT_ROWS,
            materialize_deletions_threshold: 0.0,
            ..CompactionOptions::default()
        };
        compact_files(&mut ds, options, None).await.map_err(lerr)?;
        let policy = CleanupPolicyBuilder::default()
            .before_timestamp(
                chrono::DateTime::from_timestamp_micros(cutoff.min(now))
                    .unwrap_or_else(chrono::Utc::now),
            )
            .error_if_tagged_old_versions(false)
            .build();
        let stats = ds.cleanup_with_policy(policy).await.map_err(lerr)?;
        report.versions_removed += stats.old_versions;
        report.bytes_removed += stats.bytes_removed;

        let ds = tables
            .latest(name)
            .await?
            .ok_or_else(|| Error::Storage(format!("{name} vanished during gc")))?;
        if name.starts_with("cache:") {
            caches.push((name.clone(), ds.clone()));
        }
        kept_tags.sort_unstable();
        kept_tags.dedup();
        let mut versions = vec![ds.clone()];
        for v in kept_tags {
            if v != ds.version().version
                && let Ok(old) = ds.checkout_version(v).await
            {
                versions.push(old);
            }
        }
        for v in &versions {
            if let Some(t) = RefTarget::of(v) {
                kept_ref_versions.insert((t.table, t.version));
            }
        }
        if !name.starts_with("cache:") {
            kept_tables.extend(versions.iter().cloned());
        }
        kept_versions.extend(versions);
    }

    for (name, ds) in &caches {
        report.cache_entries_removed += prune_cache(tables, name, ds, &kept_tables, cutoff).await?;
    }
    report.blobs_removed = prune_blobs(tables, catalog, &kept_versions, jobs.blob_cutoff).await?;

    for job in &jobs.dropped {
        catalog.mark_collected(job).await?;
    }
    report.jobs_collected = jobs.dropped.into_iter().collect();
    report.jobs_collected.sort();
    Ok(report)
}

fn context() -> Result<SessionContext> {
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(FairSpillPool::new(GC_MEMORY)))
        .build_arc()
        .map_err(Error::sql)?;
    let config = SessionConfig::new()
        .with_target_partitions(1)
        .set_bool("datafusion.optimizer.prefer_hash_join", false);
    Ok(SessionContext::new_with_config_rt(config, runtime))
}

fn frame(ctx: &SessionContext, ds: &Dataset) -> Result<DataFrame> {
    ctx.read_table(Arc::new(LanceTableProvider::new(
        Arc::new(ds.clone()),
        false,
        false,
    )))
    .map_err(Error::sql)
}

/// Remove cache entries older than the retention window that no kept cell refers to. The
/// anti-join sorts and spills, so no key set is ever held whole.
async fn prune_cache(
    tables: &Tables,
    name: &str,
    latest: &Dataset,
    kept: &[Dataset],
    cutoff: i64,
) -> Result<u64> {
    let versions = latest.versions().await.map_err(lerr)?;
    let Some(cut) = versions
        .iter()
        .filter(|v| v.timestamp.timestamp_micros() < cutoff)
        .map(|v| v.version)
        .max()
    else {
        return Ok(0);
    };
    let old = latest.checkout_version(cut).await.map_err(lerr)?;
    let ctx = context()?;
    let mut refs: Option<DataFrame> = None;
    for ds in kept {
        for f in ds.schema().fields.iter() {
            let is_key = f.name == KEY_COLUMN || f.name.starts_with("__fg_key_");
            if !is_key {
                continue;
            }
            let df = frame(&ctx, ds)?
                .filter(col(format!("\"{}\"", f.name)).is_not_null())
                .map_err(Error::sql)?
                .select(vec![col(format!("\"{}\"", f.name)).alias("k")])
                .map_err(Error::sql)?;
            refs = Some(match refs {
                None => df,
                Some(r) => r.union(df).map_err(Error::sql)?,
            });
        }
    }
    let candidates = frame(&ctx, &old)?
        .select(vec![col(CACHE_KEY)])
        .map_err(Error::sql)?;
    let unreferenced = match refs {
        None => candidates,
        Some(r) => candidates
            .join(
                r,
                datafusion::logical_expr::JoinType::LeftAnti,
                &[CACHE_KEY],
                &["k"],
                None,
            )
            .map_err(Error::sql)?,
    };
    let mut stream = unreferenced.execute_stream().await.map_err(Error::sql)?;
    let mut removed = 0u64;
    let mut pending: Vec<String> = Vec::new();
    while let Some(b) = stream.try_next().await.map_err(Error::sql)? {
        for i in 0..b.num_rows() {
            if let Some(k) = fg_tables::key_at(b.column(0).as_ref(), i) {
                pending.push(format!("X'{}'", k.to_hex()));
            }
        }
        while pending.len() >= DELETE_CHUNK {
            let chunk: Vec<String> = pending.drain(..DELETE_CHUNK).collect();
            removed += chunk.len() as u64;
            tables
                .delete(name, &format!("{CACHE_KEY} IN ({})", chunk.join(", ")))
                .await?;
        }
    }
    if !pending.is_empty() {
        removed += pending.len() as u64;
        tables
            .delete(name, &format!("{CACHE_KEY} IN ({})", pending.join(", ")))
            .await?;
    }
    Ok(removed)
}

fn is_blob(f: &Field) -> bool {
    f.metadata().get("fg.blob").is_some_and(|v| v == "1")
}

/// Blob hashes in a column: values of blob fields, inside structs and lists too.
fn blob_hashes(a: &ArrayRef, f: &Field, out: &mut Vec<Key>) {
    if is_blob(f) {
        if let Some(s) = a.as_string_opt::<i32>() {
            for i in 0..s.len() {
                if s.is_valid(i)
                    && let Some(k) = Key::from_hex(s.value(i))
                {
                    out.push(k);
                }
            }
        }
        return;
    }
    match f.data_type() {
        DataType::Struct(fields) => {
            let s = a.as_struct();
            for (child, cf) in s.columns().iter().zip(fields.iter()) {
                blob_hashes(child, cf, out);
            }
        }
        DataType::List(inner) => blob_hashes(a.as_list::<i32>().values(), inner, out),
        DataType::LargeList(inner) => blob_hashes(a.as_list::<i64>().values(), inner, out),
        _ => {}
    }
}

fn has_blob_fields(f: &Field) -> bool {
    is_blob(f)
        || match f.data_type() {
            DataType::Struct(fields) => fields.iter().any(|c| has_blob_fields(c)),
            DataType::List(inner) | DataType::LargeList(inner) => has_blob_fields(inner),
            _ => false,
        }
}

fn batch_blobs(b: &RecordBatch, out: &mut Vec<Key>) {
    let schema = b.schema();
    for (i, f) in schema.fields().iter().enumerate() {
        blob_hashes(b.column(i), f, out);
    }
}

/// Erase blobs older than `cutoff` that no kept version and no call result refers to.
/// Both the referenced hashes and the erasable ones are external sorted sets (`KeySet`),
/// so memory stays bounded however many blobs there are; one merge finds the difference.
async fn prune_blobs(
    tables: &Tables,
    catalog: &Catalog,
    kept: &[Dataset],
    cutoff: i64,
) -> Result<u64> {
    let mut referenced = KeySet::new(KEYSET_CAP);
    let mut found = Vec::new();
    for ds in kept {
        let schema = arrow::datatypes::Schema::from(ds.schema());
        let cols: Vec<String> = schema
            .fields()
            .iter()
            .filter(|f| has_blob_fields(f))
            .map(|f| f.name().clone())
            .collect();
        if cols.is_empty() {
            continue;
        }
        let mut stream = tables.scan_stream(ds, Some(&cols), None, 8192).await?;
        while let Some(b) = stream.try_next().await.map_err(lerr)? {
            batch_blobs(&b, &mut found);
            referenced.extend(found.drain(..))?;
        }
    }
    let blobs = tables.store().blobs();
    for call in catalog.calls().await? {
        let Some(h) = call.result_blob else { continue };
        if let Ok(bytes) = blobs.read(&h).await
            && let Ok(reader) = arrow_ipc::reader::StreamReader::try_new(bytes.as_slice(), None)
        {
            for b in reader.flatten() {
                batch_blobs(&b, &mut found);
                referenced.extend(found.drain(..))?;
            }
        }
        if let Some(k) = Key::from_hex(&h) {
            referenced.push(k)?;
        }
    }
    let mut old = KeySet::new(KEYSET_CAP);
    let mut listing = blobs.list_stream();
    while let Some((hash, modified)) = listing.try_next().await? {
        if modified < cutoff
            && let Some(k) = Key::from_hex(&hash)
        {
            old.push(k)?;
        }
    }
    let gone = missing_from(old, referenced)?;
    let hashes: Vec<String> = gone.iter().map(Key::to_hex).collect();
    blobs.remove_many(&hashes, cutoff).await?;
    Ok(gone.len() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retention_units() {
        assert_eq!(parse_retention("0").unwrap(), Duration::ZERO);
        assert_eq!(parse_retention("90").unwrap(), Duration::from_secs(90));
        assert_eq!(parse_retention("15m").unwrap(), Duration::from_secs(900));
        assert_eq!(parse_retention("7d").unwrap(), DEFAULT_RETENTION);
        assert!(parse_retention("1w").is_err());
    }
}
