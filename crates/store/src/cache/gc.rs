//! Retention and `fg gc` (design §4 "Controlling what is stored", §8 "Retention").
//!
//! A job is kept while it runs, when it is pinned, or when it finished within the retention
//! window. GC keeps the latest version of every table, the versions kept jobs read or wrote
//! (their Lance tags), and the input versions that kept versions of reference views name.
//! It removes every other version, compacts, drops the data of removed recipes, and erases
//! cache entries and blobs nothing kept refers to, in every store root, and the copies a
//! move to another root left behind, and the entries a newer computation of their key
//! replaced. The history of a collected job goes too, unless a
//! current definition, a kept version or a kept call needs it (`history`); reading a removed
//! version is `VersionGone`.

use std::cmp::Reverse;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use crate::cache::keyset::{KEYSET_CAP, KeySet, missing_from};
use crate::catalog::{Catalog, now_micros};
use crate::tables::{
    Compaction, KEY_COLUMN, RefTarget, Tables, internal_key_column, internal_recipe_column,
    parse_ref_tag,
};
use crate::{batch_blobs, has_blob_fields};
use arrow::array::{Array, AsArray};
use arrow::datatypes::{DataType, UInt64Type};
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::{JoinType, col};
use datafusion::prelude::{DataFrame, SessionConfig, SessionContext};
use fg_core::{Error, Key, Result};
use futures::TryStreamExt;
use lance::Dataset;
use lance::datafusion::LanceTableProvider;
use lance::dataset::cleanup::CleanupPolicyBuilder;
use lance::dataset::transaction::Operation;

use crate::cache::store::{CACHE_KEY, ENTRY_COLUMN, ENTRY_ROW, ENTRY_TABLE};

/// Memory the anti-join of cache keys may use before it spills to disk.
const GC_MEMORY: usize = 256 << 20;
const DELETE_CHUNK: usize = 8192;
/// The index of a 1→N op's child in its entries (`fg_node::execution`'s `INDEX`).
const CHILD_INDEX: &str = "__fg_index";

/// What one GC run removed.
#[derive(Debug, Default)]
pub struct GcReport {
    pub jobs_collected: Vec<String>,
    /// Jobs whose history (`fg.jobs`, `fg.calls`, `fg.logs`, `fg.errors`, `fg.edges`, their
    /// graphs and code) retention removed.
    pub jobs_forgotten: Vec<String>,
    pub versions_removed: u64,
    pub bytes_removed: u64,
    pub columns_dropped: Vec<String>,
    pub cache_entries_removed: u64,
    pub blobs_removed: u64,
    /// Copies of tables and caches left in a store root they moved away from.
    pub copies_removed: u64,
    /// Rows of `fg.workers` of exited processes started before the window.
    pub workers_removed: u64,
}

impl GcReport {
    /// What `fg gc` prints, as the coordinator sends it.
    pub fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "jobs_collected": self.jobs_collected.len(),
            "jobs_forgotten": self.jobs_forgotten.len(),
            "versions_removed": self.versions_removed,
            "bytes_removed": self.bytes_removed,
            "columns_dropped": self.columns_dropped,
            "cache_entries_removed": self.cache_entries_removed,
            "blobs_removed": self.blobs_removed,
            "workers_removed": self.workers_removed,
            "copies_removed": self.copies_removed,
        })
    }
}

/// `"0"`, `"90"` (seconds), `"30s"`, `"15m"`, `"2h"`, `"7d"`.
fn parse_retention(s: &str) -> Result<Duration> {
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
const DEFAULT_RETENTION: Duration = Duration::from_secs(7 * 86_400);

/// How often the coordinator and test mode apply retention to each open project.
pub const GC_INTERVAL: Duration = Duration::from_secs(3600);

/// The retention window `FG_RETENTION` sets (`value`), else the default.
pub fn retention(value: Option<&str>) -> Result<Duration> {
    value.map_or(Ok(DEFAULT_RETENTION), parse_retention)
}

pub(crate) fn lerr(e: lance::Error) -> Error {
    Error::storage(e)
}

struct Jobs {
    /// Queued or running: their tags stay on the versions they read.
    active: HashSet<String>,
    pinned: HashSet<String>,
    dropped: HashSet<String>,
    /// Collected by an earlier run.
    collected: HashSet<String>,
    /// Blobs written after this time (µs) may belong to a job still committing.
    blob_cutoff: i64,
    /// The submission of the oldest queued or running job (µs), or `i64::MAX`.
    active_since: i64,
}

async fn classify_jobs(catalog: &Catalog, cutoff: i64) -> Result<Jobs> {
    let mut jobs = Jobs {
        active: HashSet::new(),
        pinned: HashSet::new(),
        dropped: HashSet::new(),
        collected: HashSet::new(),
        blob_cutoff: cutoff,
        active_since: i64::MAX,
    };
    for j in catalog.jobs().await? {
        let active = matches!(j.status.as_str(), "queued" | "running");
        if active {
            jobs.blob_cutoff = jobs.blob_cutoff.min(j.submitted);
            jobs.active_since = jobs.active_since.min(j.submitted);
            jobs.active.insert(j.id.clone());
        }
        if j.pinned {
            jobs.pinned.insert(j.id.clone());
        }
        let ended = j.finished.unwrap_or(j.submitted);
        if active || j.pinned || ended >= cutoff {
            continue;
        }
        if catalog.is_collected(&j.id).await? {
            jobs.collected.insert(j.id);
        } else {
            jobs.dropped.insert(j.id);
        }
    }
    Ok(jobs)
}

/// The job a tag belongs to: a job id, or the job of a call id.
pub(crate) async fn tag_job(catalog: &Catalog, tag: &str) -> Result<Option<String>> {
    if tag.starts_with("job-") {
        return Ok(Some(tag.to_string()));
    }
    if tag.starts_with("call-") {
        return Ok(catalog.call(tag).await?.map(|c| c.job));
    }
    Ok(None)
}

/// Every (table, version) a call's cursor names.
fn cursor_reads(cursor: &str) -> Vec<(String, u64)> {
    let entries: Vec<serde_json::Value> = serde_json::from_str(cursor).unwrap_or_default();
    entries
        .iter()
        .filter_map(|e| {
            Some((
                e.get("table")?.as_str()?.to_string(),
                e.get("version")?.as_u64()?,
            ))
        })
        .filter(|(_, v)| *v > 0)
        .collect()
}

/// The datasets of the project: its tables and views, and an op cache per op name.
pub(crate) async fn dataset_names(catalog: &Catalog) -> Result<Vec<String>> {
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
    Ok(names)
}

/// What `fg gc TARGET` applies retention 0 to: a table or view, `cache:<op>`, or a job,
/// which is dropped first (`p.drop(job)`) and stands for the datasets it named versions of.
pub async fn targets(tables: &Tables, catalog: &Catalog, target: &str) -> Result<BTreeSet<String>> {
    if target.starts_with("job-") {
        return Ok(crate::cache::history::drop_job(tables, catalog, target)
            .await?
            .into_iter()
            .collect());
    }
    if dataset_names(catalog).await?.iter().any(|n| n == target) {
        return Ok(BTreeSet::from([target.to_string()]));
    }
    Err(Error::NotFound(format!(
        "fg gc {target}: no table, view, op cache (cache:<op>) or job of that name"
    )))
}

/// Apply retention now; to the datasets of `now` (`targets`) with no window.
pub async fn collect(
    tables: &Tables,
    catalog: &Catalog,
    retention: Duration,
    now_for: &BTreeSet<String>,
) -> Result<GcReport> {
    let now = now_micros();
    let window = now - retention.as_micros() as i64;
    let mut jobs = classify_jobs(catalog, window).await?;
    if !now_for.is_empty() {
        jobs.blob_cutoff = now.min(jobs.active_since);
    }
    let mut report = GcReport::default();
    // The versions finished calls read (their cursors): tagged here, off the call's path, so
    // they stay as long as their job's tags would.
    let mut call_reads: HashMap<String, Vec<(String, u64)>> = HashMap::new();
    for c in catalog.calls().await? {
        if c.status == "running" || jobs.dropped.contains(&c.job) || jobs.collected.contains(&c.job)
        {
            continue;
        }
        for (table, version) in c.cursor.as_deref().map(cursor_reads).unwrap_or_default() {
            call_reads
                .entry(table)
                .or_default()
                .push((c.id.clone(), version));
        }
    }

    let deleted_recipes: Vec<(String, String)> = catalog
        .current_recipes()
        .await?
        .into_iter()
        .filter(|r| r.version.starts_with("deleted-"))
        .map(|r| (r.table_name, r.column))
        .collect();

    let names = dataset_names(catalog).await?;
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
    // The blobs that the versions left (project tables and caches) name, by the uri of their
    // store root.
    let mut referenced: HashMap<String, KeySet> = HashMap::new();
    let mut kept_tables: Vec<Dataset> = Vec::new();
    for name in &names {
        let Some(mut ds) = tables.latest(name).await? else {
            continue;
        };
        let cutoff = if now_for.contains(name) { now } else { window };
        // Before compaction: it makes a version newer than the cutoff, and the deleted
        // entries leave the store with it. Caches come after every table they refer to.
        let mut pruned = 0;
        if name.starts_with("cache:") {
            pruned = dedup_cache(tables, name, &ds).await?
                + prune_cache(tables, name, &ds, &kept_tables, cutoff).await?;
            report.cache_entries_removed += pruned;
            ds = tables
                .latest(name)
                .await?
                .ok_or_else(|| Error::Storage(format!("{name} vanished during gc")))?;
        }
        let drop: Vec<String> = deleted_recipes
            .iter()
            .filter(|(t, _)| t == name)
            .flat_map(|(_, c)| [c.clone(), internal_key_column(c), internal_recipe_column(c)])
            .filter(|c| ds.schema().field(c).is_some())
            .collect();
        if !drop.is_empty() {
            let refs: Vec<&str> = drop.iter().map(String::as_str).collect();
            ds.drop_columns(&refs).await.map_err(lerr)?;
            catalog.uncover(name, &drop).await?;
            report
                .columns_dropped
                .extend(drop.iter().map(|c| format!("{name}.{c}")));
        }
        if let Some(reads) = call_reads.get(name) {
            let tagged = ds.tags().list().await.map_err(lerr)?;
            for (call, version) in reads {
                if !tagged.contains_key(call) && ds.checkout_version(*version).await.is_ok() {
                    ds.tags().create(call, *version).await.map_err(lerr)?;
                }
            }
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
                // The latest version stays, and so does every job's name for it. A target
                // keeps the versions of pinned and running jobs only.
                Some(job)
                    if (jobs.dropped.contains(&job)
                        || jobs.collected.contains(&job)
                        || (now_for.contains(name)
                            && !jobs.active.contains(&job)
                            && !jobs.pinned.contains(&job)))
                        && contents.version != latest =>
                {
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
        // Compaction keeps the rows: the names of the version it replaced move to its result,
        // so they no longer keep the files that hold deleted rows. A commit between the two
        // (a running job's) leaves them where they are, and so does a running job, which may
        // be reading the version it named.
        if let Some((from, to)) = tables.compact(name, Compaction::Purge).await?
            && same_rows(tables, name, from, to).await?
        {
            for (tag, contents) in ds.tags().list().await.map_err(lerr)? {
                let reading = match tag_job(catalog, &tag).await? {
                    Some(job) => jobs.active.contains(&job),
                    None => false,
                };
                if contents.version == from && !reading {
                    ds.tags().update(&tag, to).await.map_err(lerr)?;
                }
            }
        }
        if pruned > 0 {
            crate::cache::store::reindex(tables, name).await?;
        }
        let ds = tables
            .latest(name)
            .await?
            .ok_or_else(|| Error::Storage(format!("{name} vanished during gc")))?;
        // With no retention window, the versions this run made before its last one go too.
        let until = match cutoff == now {
            true => chrono::Utc::now(),
            false => chrono::DateTime::from_timestamp_micros(cutoff.min(now))
                .unwrap_or_else(chrono::Utc::now),
        };
        let policy = CleanupPolicyBuilder::default()
            .before_timestamp(until)
            .error_if_tagged_old_versions(false)
            .build();
        tables.removing_versions(name)?;
        let stats = ds.cleanup_with_policy(policy).await.map_err(lerr)?;
        report.versions_removed += stats.old_versions;
        report.bytes_removed += stats.bytes_removed;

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
        let root = match tables.store_of(name)? {
            Some(s) => s.uri().to_string(),
            None => tables.store().uri().to_string(),
        };
        let refs = referenced
            .entry(root)
            .or_insert_with(|| KeySet::new(KEYSET_CAP));
        version_blobs(&ds, refs).await?;
    }

    // A root this process cannot open keeps what it holds: a table placed in one failed
    // the gc above, naming the root.
    let mut roots = vec![None];
    for (uri, id) in catalog.stores().await? {
        if uri != tables.store().uri()
            && let Ok(s) = tables.attach(&uri, Some(&id), catalog.project()).await
        {
            roots.push(Some(s));
        }
    }
    for root in &roots {
        let store = root.as_deref().unwrap_or(tables.store());
        for name in &names {
            if tables.remove_moved_copy(name, store).await? {
                report.copies_removed += 1;
            }
        }
        let refs = referenced
            .remove(store.uri())
            .unwrap_or_else(|| KeySet::new(KEYSET_CAP));
        let home = root.is_none();
        report.blobs_removed +=
            prune_blobs(store, home.then_some(catalog), refs, jobs.blob_cutoff).await?;
    }

    for job in &jobs.dropped {
        catalog.mark_collected(job).await?;
    }
    let ended = jobs
        .dropped
        .iter()
        .chain(&jobs.collected)
        .cloned()
        .collect();
    report.jobs_forgotten = crate::cache::history::forget(tables, catalog, &names, ended).await?;
    report.workers_removed = catalog.forget_workers(window).await?;
    report.jobs_collected = jobs.dropped.into_iter().collect();
    report.jobs_collected.sort();
    Ok(report)
}

/// Whether version `to` of `table` holds the rows of `from`: the versions between them only
/// reserved fragment ids (a compaction's own).
async fn same_rows(tables: &Tables, table: &str, from: u64, to: u64) -> Result<bool> {
    let Some(ds) = tables.latest(table).await? else {
        return Ok(false);
    };
    for v in from + 1..to {
        match ds.read_transaction_by_version(v).await.map_err(lerr)? {
            Some(t) if matches!(t.operation, Operation::ReserveFragments { .. }) => {}
            _ => return Ok(false),
        }
    }
    Ok(true)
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
            .join(r, JoinType::LeftAnti, &[CACHE_KEY], &["k"], None)
            .map_err(Error::sql)?,
    };
    let mut stream = unreferenced.execute_stream().await.map_err(Error::sql)?;
    let mut removed = 0u64;
    let mut pending: Vec<String> = Vec::new();
    while let Some(b) = stream.try_next().await.map_err(Error::sql)? {
        for i in 0..b.num_rows() {
            if let Some(k) = crate::tables::key_at(b.column(0).as_ref(), i) {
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

/// Remove the entries a newer computation of their key replaced: per cell an entry names
/// (or per key, for entries holding a value) all but the newest; for a 1→N op all but the
/// newest computation's children, which end, scanning back, at index 0 or a marker row.
/// Scan order is append order (compaction rewrites adjacent fragments in place).
async fn dedup_cache(tables: &Tables, name: &str, ds: &Dataset) -> Result<u64> {
    // A key is computed twice when two entries start a computation (1→N) or share a unit.
    let (unit, start, group) = match ds.schema().field(CHILD_INDEX) {
        Some(_) => (
            format!("CAST({CHILD_INDEX} AS VARCHAR)"),
            format!("{CHILD_INDEX} IS NULL OR {CHILD_INDEX} = 0"),
            "WHERE s GROUP BY k",
        ),
        None => {
            let cols = [ENTRY_TABLE, ENTRY_COLUMN, ENTRY_ROW];
            let cols = cols.map(|c| match ds.schema().field(c) {
                Some(_) => format!("\"{c}\", "),
                None => String::new(),
            });
            let unit = format!("concat_ws('/', {}'')", cols.concat());
            (unit, "false".into(), "GROUP BY k, u")
        }
    };
    let ctx = context()?;
    let provider = LanceTableProvider::new(Arc::new(ds.clone()), false, true);
    ctx.register_table("c", Arc::new(provider))
        .map_err(Error::sql)?;
    let rows = ctx
        .sql(&format!(
            "WITH e AS (SELECT {CACHE_KEY} AS k, {unit} AS u, {start} AS s, _rowaddr AS a FROM c) \
             SELECT k, u, s, a FROM e WHERE k IN (SELECT k FROM e {group} HAVING count(*) > 1) \
             ORDER BY k"
        ))
        .await
        .map_err(Error::sql)?;
    let order: HashMap<u64, u64> = (ds.get_fragments().iter().enumerate())
        .map(|(at, f)| (f.id() as u64, (at as u64) << 32))
        .collect();
    let mut stream = rows.execute_stream().await.map_err(Error::sql)?;
    let (mut key, mut entries, mut gone, mut removed) = (None, Vec::new(), Vec::new(), 0);
    loop {
        let b = stream.try_next().await.map_err(Error::sql)?;
        if let Some(b) = &b {
            let u = arrow::compute::cast(b.column(1), &DataType::Utf8).map_err(Error::storage)?;
            let (u, addr) = (
                u.as_string::<i32>(),
                b.column(3).as_primitive::<UInt64Type>(),
            );
            for i in 0..b.num_rows() {
                let k = crate::tables::key_at(b.column(0).as_ref(), i);
                if k != key {
                    replaced(&mut entries, &mut gone);
                    key = k;
                }
                let a = addr.value(i);
                let at = order.get(&(a >> 32)).copied().unwrap_or(0) | (a & 0xffff_ffff);
                let unit = u.is_valid(i).then(|| u.value(i).to_string());
                entries.push((Reverse(at), unit, b.column(2).as_boolean().value(i), a));
            }
        } else {
            replaced(&mut entries, &mut gone);
        }
        if gone.len() >= DELETE_CHUNK || b.is_none() {
            removed += gone.len() as u64;
            tables.delete_rows(name, &std::mem::take(&mut gone)).await?;
        }
        if b.is_none() {
            return Ok(removed);
        }
    }
}

/// Of one key's entries, the row addresses of those replaced: newest first, an entry is
/// replaced once its unit came up already or its computation's first entry passed.
fn replaced(entries: &mut Vec<(Reverse<u64>, Option<String>, bool, u64)>, gone: &mut Vec<u64>) {
    entries.sort_unstable();
    let (mut seen, mut done) = (HashSet::new(), false);
    for (_, unit, start, a) in entries.drain(..) {
        if done || !seen.insert(unit) {
            gone.push(a);
        }
        done |= start;
    }
}

/// Add to `refs` the blobs every version of `latest`'s dataset names: the latest, those
/// inside the window and the tagged ones. Versions share fragments, so each fragment is read
/// once per set of data files, deletions and blob columns.
async fn version_blobs(latest: &Dataset, refs: &mut KeySet) -> Result<()> {
    type Seen = (u64, Vec<String>, Option<(u64, u64)>, Vec<String>);
    let mut seen: HashSet<Seen> = HashSet::new();
    let mut found = Vec::new();
    for v in latest.versions().await.map_err(lerr)? {
        let ds = match v.version == latest.version().version {
            true => latest.clone(),
            false => latest.checkout_version(v.version).await.map_err(lerr)?,
        };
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
        let fragments: Vec<_> = ds
            .get_fragments()
            .iter()
            .map(|f| f.metadata().clone())
            .filter(|f| {
                seen.insert((
                    f.id,
                    f.files.iter().map(|d| d.path.clone()).collect(),
                    f.deletion_file.as_ref().map(|d| (d.read_version, d.id)),
                    cols.clone(),
                ))
            })
            .collect();
        if fragments.is_empty() {
            continue;
        }
        let mut scan = ds.scan();
        scan.project(&cols).map_err(lerr)?;
        scan.with_fragments(fragments);
        scan.batch_size(8192);
        let mut stream = scan.try_into_stream().await.map_err(lerr)?;
        while let Some(b) = stream.try_next().await.map_err(lerr)? {
            batch_blobs(&b, &mut found);
            refs.extend(found.drain(..))?;
        }
    }
    Ok(())
}

/// Erase blobs of `store` older than `cutoff` that no version in it refers to (`referenced`),
/// nor, in the project's store (`catalog`), a call result, a job's code bundle or its
/// pickled call sites.
/// Both the referenced hashes and the erasable ones are external sorted sets (`KeySet`),
/// so memory stays bounded however many blobs there are; one merge finds the difference.
async fn prune_blobs(
    store: &crate::Store,
    catalog: Option<&Catalog>,
    mut referenced: KeySet,
    cutoff: i64,
) -> Result<u64> {
    let mut found = Vec::new();
    let blobs = store.blobs();
    if let Some(catalog) = catalog {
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
        for job in catalog.jobs().await? {
            if let Some(k) = job.bundle.as_deref().and_then(Key::from_hex) {
                referenced.push(k)?;
            }
        }
        for code in catalog.job_codes().await? {
            let code: serde_json::Value = serde_json::from_str(&code).map_err(Error::protocol)?;
            if let Some(k) = code["entry"].as_str().and_then(Key::from_hex) {
                referenced.push(k)?;
            }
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

    #[tokio::test]
    async fn dedup_keeps_the_newest_value_of_a_key_after_compaction() {
        use arrow::array::{ArrayRef, Int64Array, RecordBatch};
        use arrow::datatypes::Int64Type;

        let tmp = fg_testing::TempStore::new();
        let store = crate::Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let tables = Tables::new(store);
        let keys: Vec<Key> = (0..20u8).map(|i| Key::of(&[i])).collect();
        let entry = |i: usize, v: i64| {
            RecordBatch::try_from_iter([
                (CACHE_KEY, crate::tables::key_array([Some(keys[i])])),
                ("value", Arc::new(Int64Array::from(vec![v])) as ArrayRef),
            ])
            .unwrap()
        };
        for (i, v) in (0..20).map(|i| (i, i as i64)).chain([(3, 1003), (7, 1007)]) {
            tables
                .append_rows("cache:op", vec![entry(i, v)])
                .await
                .unwrap();
        }
        tables.compact("cache:op", Compaction::Merge).await.unwrap();
        let ds = tables.latest("cache:op").await.unwrap().unwrap();
        assert_eq!(dedup_cache(&tables, "cache:op", &ds).await.unwrap(), 2);
        crate::cache::store::reindex(&tables, "cache:op")
            .await
            .unwrap();
        let cache = crate::cache::OpCache::open(&tables, "op", "job-1")
            .await
            .unwrap();
        let got = cache.cells(&tables, &keys).await.unwrap().unwrap();
        assert_eq!(got.num_rows(), 20);
        let v = got
            .column_by_name("value")
            .unwrap()
            .as_primitive::<Int64Type>();
        for (k, at) in crate::cache::entry_keys(&got).into_iter().zip(0..) {
            let i = keys.iter().position(|x| Some(x.stored()) == k).unwrap() as i64;
            assert_eq!(v.value(at), if i == 3 || i == 7 { 1000 + i } else { i });
        }
    }

    #[test]
    fn retention_units() {
        assert_eq!(parse_retention("0").unwrap(), Duration::ZERO);
        assert_eq!(parse_retention("90").unwrap(), Duration::from_secs(90));
        assert_eq!(parse_retention("15m").unwrap(), Duration::from_secs(900));
        assert_eq!(parse_retention("7d").unwrap(), DEFAULT_RETENTION);
        assert!(parse_retention("1w").is_err());
    }
}
