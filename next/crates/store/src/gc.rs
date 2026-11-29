//! Retention and drops (spec 5.55, 5.56, 5.60). Plans only: every commit goes through the
//! per-table queue; tag and file deletes and catalog rows happen here.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow::array::{BooleanArray, RecordBatch};
use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_schema::Schema;
use fg_core::{Error, Key, Result, StoredKey};
use futures::{StreamExt, TryStreamExt};
use lance::Dataset;
use lance::index::DatasetIndexExt;
use lance_table::format::Fragment;
use lance_table::io::commit::ManifestNamingScheme;
use object_store::path::Path;
use parking_lot::Mutex;
use serde::Serialize;

use crate::cache::keyset::{KEYSET_CAP, KeySet, missing_from};
use crate::cache::store::{CACHE_KEY, ENTRY_INDEX};
use crate::catalog::db::{Catalog, VersionKind, VersionRow};
use crate::catalog::records::{JobRow, RecipeRow};
use crate::commit::{CommitBatch, Maintenance, ReadFragment, RewriteGroup};
use crate::lance_err;
use crate::layout::Store;
use crate::tables::columns::{internal_key_column, internal_recipe_column, key_at};
use crate::tables::write::{DeleteRows, FragmentDeletes, resolve_deletes};
use crate::tables::{Head, Tables};

/// The hourly timer (UD042-UD044).
pub const GC_INTERVAL: Duration = Duration::from_secs(3600);
/// The default retention window: 7 days.
const DEFAULT_RETENTION: Duration = Duration::from_secs(7 * 86_400);
/// Minimum age before sweeping an uncommitted file when concurrent writers may be active,
/// so an in-flight node PUT that has not yet reached `Publish` is never deleted under
/// `fg gc <table>` (`older = now`).
const UNCOMMITTED_GRACE: Duration = Duration::from_secs(60);
/// Cap on untagged version retention for internal non-time-travel tables (`blobs.lance` and
/// `cache:*`): active readers are already pinned via `live.live_versions`, and user queries
/// never run `FOR VERSION AS OF` on these tables.
const INTERNAL_VERSION_RETENTION: Duration = Duration::from_secs(300);
/// Bounded concurrency for reading kept manifests during GC.
const GC_MANIFEST_CONCURRENCY: usize = 32;
/// The system tables holding per-job rows (`DeleteRows::Job`).
const JOB_ROWS: [&str; 3] = ["fg.calls", "fg.errors", "fg.logs"];

/// The coordinator's in-memory live set (spec 5.60): `live_files`, the files named by queued
/// or in-flight parts and uncommitted node PUTs (`Publisher::live_files`); `live_versions`,
/// (table URI, version) of the `InputHead.version` of every live lease; `open_fragments`,
/// per-table fragment ids currently held open by active leases/writers; `idle`, true only
/// when the caller guarantees no concurrent node PUTs are in flight (skips the 60 s grace).
pub struct Collect {
    pub live_files: Mutex<KeySet>,
    pub live_versions: Vec<(String, u64)>,
    pub open_fragments: HashMap<String, BTreeSet<u64>>,
    pub idle: bool,
}

impl Default for Collect {
    fn default() -> Self {
        Collect {
            live_files: Mutex::new(KeySet::new(KEYSET_CAP)),
            live_versions: Vec::new(),
            open_fragments: HashMap::new(),
            idle: false,
        }
    }
}

/// Output of [`drop_plan`]: the Lance commit batches to submit FIRST, plus the deferred
/// catalog cleanup to commit via [`DropPlan::finish`] ONLY AFTER all Lance commits succeed.
pub struct DropPlan {
    pub batches: Vec<CommitBatch>,
    action: DropAction,
}

enum DropAction {
    None,
    Table {
        name: String,
        written: Vec<String>,
    },
    Job {
        job: String,
        tags: Vec<String>,
        old_ops: Vec<(String, String)>,
        old_recipes: Vec<(String, String, String)>,
    },
}

impl DropPlan {
    /// Applies the catalog mutations (and job tag deletes) AFTER all `self.batches` have
    /// committed to Lance. Calling `finish` after Lance commits ensures a failed Lance
    /// commit never leaves the catalog mutated.
    pub async fn finish(self, tables: &Tables, catalog: &Catalog, project: &str) -> Result<()> {
        match self.action {
            DropAction::None => Ok(()),
            DropAction::Table { name, written } => {
                let mut tx = catalog.begin().await?;
                for t in &written {
                    tx.delete_source(project, t, &name).await?;
                }
                tx.remove_coverage(project, &name, None).await?;
                tx.drop_table(project, &name).await?;
                tx.commit().await
            }
            DropAction::Job {
                job,
                tags,
                old_ops,
                old_recipes,
            } => {
                for t in &tags {
                    tables.tag_delete(t, &job).await?;
                }
                let mut tx = catalog.begin().await?;
                tx.mark_collected(project, &job).await?;
                tx.forget_ops(project, &old_ops).await?;
                tx.forget_recipes(project, &old_recipes).await?;
                tx.forget_jobs(project, std::slice::from_ref(&job)).await?;
                tx.commit().await
            }
        }
    }
}

/// The `p.gc()` report, returned as that dict (`__init__.pyi:236-238`).
#[derive(Clone, Debug, Default, Serialize)]
pub struct Collected {
    pub jobs_collected: u64,
    pub jobs_forgotten: u64,
    pub versions_removed: u64,
    pub bytes_removed: u64,
    pub cache_entries_removed: u64,
    pub blobs_removed: u64,
    pub copies_removed: u64,
    pub workers_removed: u64,
    pub columns_dropped: u64,
}

impl Collected {
    pub fn to_json(&self) -> serde_json::Value {
        serde_json::to_value(self).unwrap_or_default()
    }
}

/// `FG_RETENTION` parsed, default 7 days (kept, `S/cache/gc.rs:104-113`).
pub fn retention(value: Option<&str>) -> Result<Duration> {
    value.map_or(Ok(DEFAULT_RETENTION), parse_retention)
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

/// The datasets a `fg gc <target>` names: a table or view, `cache:<op>`, or a job id, which
/// stands for the tables it wrote (`jobs.outputs`).
pub async fn targets(
    tables: &Tables,
    catalog: &Catalog,
    project: &str,
    target: &str,
) -> Result<BTreeSet<String>> {
    let _ = tables;
    if target.starts_with("job-") && catalog.job(project, target).await?.is_some() {
        return Ok(catalog
            .job_tables(project, target)
            .await?
            .into_iter()
            .collect());
    }
    if dataset_names(catalog, project)
        .await?
        .iter()
        .any(|n| n == target)
    {
        return Ok(BTreeSet::from([target.to_string()]));
    }
    Err(Error::NotFound(format!(
        "fg gc {target}: no table, view, op cache (cache:<op>) or job of that name"
    )))
}

/// Retention pass (spec 5.55, 5.60): collected jobs' tags are deleted first, then the
/// batches are returned for the queue; versions and unnamed files older than `keep` go here.
/// The datasets `target` names get window 0; a job target is dropped first (`drop_plan`).
// plan gap: `PermissionDenied` while claimed (`Store::check_not_claimed`) is left to the
// caller: the coordinator, which owns the claim, calls this too, and `collect` cannot tell.
pub async fn collect(
    tables: &Tables,
    catalog: &Catalog,
    project: &str,
    target: Option<&str>,
    keep: Duration,
    now: SystemTime,
    live: &Collect,
) -> Result<(Vec<CommitBatch>, Collected)> {
    let mut report = Collected::default();
    let mut batches = Vec::new();
    let older_than = now.checked_sub(keep).unwrap_or(UNIX_EPOCH);
    let targeted = match target {
        Some(t) => targets(tables, catalog, project, t).await?,
        None => BTreeSet::new(),
    };
    if let Some(t) = target.filter(|t| t.starts_with("job-")) {
        let plan = drop_plan(tables, catalog, project, t).await?;
        batches.extend(plan.batches);
        // Mark the dropped job collected and clean its catalog history; its system-table
        // Delete batches ride `batches` below.
        let deferred = DropPlan {
            batches: Vec::new(),
            action: plan.action,
        };
        deferred.finish(tables, catalog, project).await?;
    }

    // Jobs past the window: their tags go first (risks-lance R18), then they are collected.
    let collected_now = collected_jobs(catalog, project, now, keep).await?;
    let jobs = catalog.jobs(project, usize::MAX).await?;
    let latest = catalog.last_versions(project).await?;
    for job in &collected_now {
        for t in catalog.job_tables(project, job).await? {
            tables.tag_delete(&t, job).await?;
        }
    }
    let mut tx = catalog.begin().await?;
    for job in &collected_now {
        tx.mark_collected(project, job).await?;
    }
    tx.commit().await?;
    report.jobs_collected = collected_now.len() as u64;

    // Versions spared besides tags (spec 5.60): running jobs' inputs, running calls' cursors,
    // `{"version": v}` cursors and live leases.
    let mut spared: HashMap<String, BTreeSet<u64>> = HashMap::new();
    let readers = catalog
        .running_inputs(project)
        .await?
        .into_iter()
        .chain(catalog.running_cursors(project).await?);
    for (t, v) in readers
        .flat_map(|j| table_versions_of(&j))
        .chain(catalog.cursor_versions(project).await?)
    {
        spared.entry(t).or_default().insert(v);
    }
    // job → table → (version, strong, expired) of the tag it holds; pinned, running, or latest-version jobs are strong.
    let cutoff = micros(now.checked_sub(keep).unwrap_or(UNIX_EPOCH));
    let collected = catalog.collected(project).await?;
    let mut tags_of: HashMap<String, Vec<(String, u64, bool, bool)>> = HashMap::new();
    for j in jobs.iter().filter(|j| !collected.contains_key(&j.id)) {
        let active = matches!(j.status.as_str(), "queued" | "running");
        for (t, v) in table_versions_of(&j.outputs) {
            let is_latest = latest.get(&t) == Some(&v);
            let strong = j.pinned || active || is_latest;
            let expired = !strong && j.finished.unwrap_or(j.submitted) < cutoff;
            tags_of
                .entry(t)
                .or_default()
                .push((j.id.clone(), v, strong, expired));
        }
    }

    let recipes = catalog.recipes(project).await?;
    let removed: Vec<(String, String)> = latest_recipes(&recipes)
        .into_values()
        .filter(|r| r.removed())
        .map(|r| (r.table_name.clone(), r.column.clone()))
        .collect();
    let mut sweep: Vec<(Arc<Store>, Key, Path, u64)> = Vec::new();
    let mut live_cells: Vec<StoredKey> = Vec::new();
    let mut live_blobs = KeySet::new(KEYSET_CAP);
    let mut names = dataset_names(catalog, project).await?;
    if !names.iter().any(|n| n == "blobs.lance") && head_opt(tables, "blobs.lance").await?.is_some()
    {
        names.push("blobs.lance".to_string());
    }
    let grace_cutoff = if live.idle {
        now
    } else {
        now.checked_sub(UNCOMMITTED_GRACE).unwrap_or(UNIX_EPOCH)
    };
    let active_jobs: BTreeSet<&str> = jobs
        .iter()
        .filter(|j| matches!(j.status.as_str(), "queued" | "running"))
        .map(|j| j.id.as_str())
        .collect();
    for name in &names {
        let Some(head) = head_opt(tables, name).await? else {
            continue;
        };
        let store = tables.store_for(name)?;
        let rel = tables.rel(name);
        let zero = targeted.contains(name);
        let is_cache = name.starts_with("cache:");
        let mut tagged: BTreeSet<u64> = spared.get(name).cloned().unwrap_or_default();
        let uri = tables.uri(name)?;
        tagged.extend(
            live.live_versions
                .iter()
                .filter(|(u, _)| *u == uri)
                .map(|(_, v)| *v),
        );
        let job_tags: HashMap<&str, (u64, bool, bool)> = tags_of
            .get(name)
            .map(|v| {
                v.iter()
                    .map(|(j, v, s, exp)| (j.as_str(), (*v, *s, *exp)))
                    .collect()
            })
            .unwrap_or_default();
        let existing_tags = list_tags(&store, &rel).await?;
        let mut tag_versions: Vec<(String, Option<u64>)> = Vec::with_capacity(existing_tags.len());
        for tag in existing_tags {
            if tag.starts_with("literal-") {
                if tables
                    .tag_version(name, &tag)
                    .await?
                    .is_some_and(|v| v != head.version)
                {
                    tables.tag_move(name, &tag, head.version).await?;
                }
                continue;
            }
            let version = if is_cache {
                // Op caches are never queried `FOR VERSION AS OF '<job>'`; only active
                // jobs need an older cache version (cell keys of pinned user-table versions
                // are preserved via `live_cells` below).
                job_tags
                    .get(tag.as_str())
                    .filter(|_| active_jobs.contains(tag.as_str()))
                    .map(|(v, _, _)| *v)
            } else {
                match job_tags.get(tag.as_str()) {
                    Some((v, strong, expired)) => (*strong || (!zero && !*expired)).then_some(*v),
                    None if collected.contains_key(&tag) || collected_now.contains(&tag) => None,
                    None => tables.tag_version(name, &tag).await?,
                }
            };
            tagged.extend(version);
            tag_versions.push((tag, version));
        }
        let window = if zero {
            Duration::ZERO
        } else if is_cache || name == "blobs.lance" {
            keep.min(INTERNAL_VERSION_RETENTION)
        } else {
            keep
        };
        // Read ALL catalog versions BEFORE calling `tx.forget_versions` so `named_files`
        // sees the complete history of every kept (tagged + in-window) version!
        let all_versions = catalog.versions(project, Some(name)).await?;
        let gone: Vec<VersionRow> =
            removable_versions_from(&all_versions, &tagged, now, window)
                .into_iter()
                .filter(|v| v.version != head.version)
                .collect();
        let gone_set: BTreeSet<u64> = gone.iter().map(|v| v.version).collect();
        let mut kept_versions: BTreeSet<u64> = all_versions
            .iter()
            .map(|v| v.version)
            .filter(|v| !gone_set.contains(v))
            .collect();
        kept_versions.insert(head.version);
        kept_versions.extend(tagged.iter().copied());

        // Compute live files across head + ALL kept versions (data, deletions, indices,
        // idbloom, records sidecars) BEFORE forgetting `gone` versions.
        let live_set = collect_table_live_files(
            tables,
            &store,
            name,
            &head,
            &all_versions,
            &kept_versions,
            &mut live_blobs,
            &mut live_cells,
        )
        .await?;

        if !gone.is_empty() {
            let base = store.path(&rel);
            let paths: Vec<Path> = gone
                .iter()
                .map(|v| ManifestNamingScheme::V2.manifest_path(&base, v.version))
                .collect();
            paths.iter().for_each(|p| store.cache.release(p.as_ref()));
            report.bytes_removed += gone.iter().map(|v| v.manifest_size).sum::<u64>();
            store.delete(paths).await?;
            let mut tx = catalog.begin().await?;
            tx.forget_versions(
                project,
                name,
                &gone.iter().map(|v| v.version).collect::<Vec<_>>(),
            )
            .await?;
            tx.commit().await?;
            report.versions_removed += gone.len() as u64;
        }

        // Remove dangling `_refs/tags/<tag>.json` pointing at removed versions or collected/expired jobs.
        for (tag, ver) in tag_versions {
            let dangling = match ver {
                None => {
                    is_cache
                        || collected.contains_key(&tag)
                        || collected_now.contains(&tag)
                        || job_tags.get(tag.as_str()).is_some_and(|(_, _, exp)| *exp)
                }
                Some(v) => gone_set.contains(&v),
            };
            if dangling {
                tables.tag_delete(name, &tag).await?;
            }
        }

        // Sweep unreferenced files under `data/`, `_deletions/`, `_fg/records/`,
        // `_fg/idbloom/`, `_fg/ids/`, and `_indices/` with safety grace period.
        let older = if zero {
            grace_cutoff
        } else {
            older_than.min(grace_cutoff)
        };
        let bloom_subdir = if name == "blobs.lance" {
            "_fg/hashbloom"
        } else {
            "_fg/idbloom"
        };
        for (subdir, named) in [
            ("data", live_set.data),
            ("_deletions", live_set.deletions),
            ("_fg/records", live_set.records),
            (bloom_subdir, live_set.idbloom),
            ("_fg/ids", KeySet::new(1)),
        ] {
            let unnamed =
                sweep_prefix(&store, &store.path(&format!("{rel}/{subdir}")), named, older).await?;
            sweep.extend(
                unnamed
                    .into_iter()
                    .map(|(k, p, n)| (store.clone(), k, p, n)),
            );
        }
        let stale_idx = sweep_indices(
            &store,
            &store.path(&format!("{rel}/_indices")),
            &live_set.index_segments,
            older,
        )
        .await?;
        sweep.extend(
            stale_idx
                .into_iter()
                .map(|(k, p, n)| (store.clone(), k, p, n)),
        );

        // Columns whose recipe was removed (`del t[c]`) go once unused (UD049).
        let drop: Vec<String> = removed
            .iter()
            .filter(|(t, _)| t == name)
            .flat_map(|(_, c)| [c.clone(), internal_key_column(c), internal_recipe_column(c)])
            .filter(|c| head.schema.field_with_name(c).is_ok())
            .collect();
        if !drop.is_empty() {
            let mut tx = catalog.begin().await?;
            tx.remove_coverage(project, name, Some(&drop)).await?;
            tx.commit().await?;
            report.columns_dropped += drop.len() as u64;
            batches.push(CommitBatch::maintenance(
                name,
                Maintenance::DropColumns(drop),
            ));
        }
        // Mostly-deleted and small closed fragments rewritten (spec 5.23 `Rules::Gc`).
        // Op caches run in one unified pass below once `live_cells` is complete so stale and
        // superseded cache entries are pruned and rewritten together without leaving deletion vectors.
        if !is_cache {
            let empty_open = BTreeSet::new();
            let open = live.open_fragments.get(name).unwrap_or(&empty_open);
            let rewrites = crate::tables::compact::compact_gc(tables, name, open).await?;
            if !rewrites.is_empty() {
                let mut b = CommitBatch::new(name, VersionKind::Gc, Vec::new());
                b.rewrites = rewrites;
                batches.push(b);
            }
        }
    }
    live_cells.sort_unstable();
    live_cells.dedup();
    let empty_open = BTreeSet::new();
    for name in names.iter().filter(|n| n.starts_with("cache:")) {
        let older = if targeted.contains(name) {
            now
        } else {
            older_than
        };
        let open = live.open_fragments.get(name).unwrap_or(&empty_open);
        if let Some((b, removed_entries)) =
            gc_cache(tables, &name["cache:".len()..], &live_cells, open, older).await?
        {
            report.cache_entries_removed += removed_entries;
            batches.push(b);
        }
    }
    // Prune dead blobs and repack under-50% pack objects (UD050), then sweep unreferenced
    // `.pack` objects under `blobs/`.
    if let Some(blobs_head) = head_opt(tables, "blobs.lance").await? {
        let blobs_store = tables.store_for("blobs.lance")?;
        let prune_older = if targeted.contains("blobs.lance") {
            now
        } else {
            older_than
        };
        let sweep_older = if targeted.contains("blobs.lance") {
            grace_cutoff
        } else {
            older_than.min(grace_cutoff)
        };
        let blobs_client = crate::blobs::Blobs::new(blobs_store.clone(), None);
        let pruned = blobs_client
            .prune(&blobs_head, live_blobs, prune_older)
            .await?;
        report.blobs_removed += pruned.dead_blobs;
        if !pruned.deletes.is_empty() || pruned.appends.is_some() {
            let mut cb = CommitBatch::new("blobs.lance", VersionKind::Gc, Vec::new());
            cb.deletes = pruned.deletes;
            if let Some(repacked) = pruned.appends {
                let schema = crate::blobs::blobs_schema();
                let (file, _) = crate::tables::write::write_fragment(
                    &blobs_store,
                    "blobs.lance",
                    &schema,
                    fg_protocol::FragmentRef::Id(0),
                    repacked,
                )
                .await?;
                cb.appends.push(file);
            }
            batches.push(cb);
        }
        let unnamed_packs = sweep_prefix(
            &blobs_store,
            &blobs_store.path("blobs"),
            pruned.live_packs,
            sweep_older,
        )
        .await?;
        sweep.extend(
            unnamed_packs
                .into_iter()
                .map(|(k, p, n)| (blobs_store.clone(), k, p, n)),
        );
    }

    // One pass over every candidate against the live files of the queue.
    let live_files = std::mem::replace(&mut *live.live_files.lock(), KeySet::new(1));
    let mut candidates = KeySet::new(KEYSET_CAP);
    candidates.extend(sweep.iter().map(|(_, k, _, _)| *k))?;
    let deletable: BTreeSet<Key> = missing_from(candidates, live_files)?.into_iter().collect();
    let mut by_store: Vec<(Arc<Store>, Vec<Path>)> = Vec::new();
    for (store, _, path, size) in sweep.into_iter().filter(|s| deletable.contains(&s.1)) {
        report.bytes_removed += size;
        store.cache.release(path.as_ref());
        match by_store.iter_mut().find(|(s, _)| Arc::ptr_eq(s, &store)) {
            Some((_, ps)) => ps.push(path),
            None => by_store.push((store, vec![path])),
        }
    }
    for (store, paths) in by_store {
        store.delete(paths).await?;
    }

    // History of collected jobs nothing kept needs (fg.jobs and per-job catalog rows, their
    // fg.calls/fg.errors/fg.logs rows).
    let needed = needed_jobs(catalog, project, &recipes, &latest, &jobs).await?;
    let ended: Vec<String> = jobs
        .iter()
        .filter(|j| {
            (collected.contains_key(&j.id) || collected_now.contains(&j.id))
                && !needed.contains_key(&j.id)
        })
        .map(|j| j.id.clone())
        .collect();
    if !ended.is_empty() {
        batches.extend(forget_history(tables, catalog, project, &ended, &recipes).await?);
    }
    report.jobs_forgotten = ended.len() as u64;
    let mut tx = catalog.begin().await?;
    report.workers_removed = tx.forget_workers(project, micros(older_than)).await?;
    tx.commit().await?;
    Ok((batches, report))
}

/// `p.drop(name)` (spec 5.56): a table or view, `cache:<op>`, or a job id. Returns a
/// [`DropPlan`] whose `batches` must be committed to Lance BEFORE calling
/// [`DropPlan::finish`] to apply the catalog mutations.
pub async fn drop_plan(
    tables: &Tables,
    catalog: &Catalog,
    project: &str,
    name: &str,
) -> Result<DropPlan> {
    if name.starts_with("job-") {
        return drop_job(tables, catalog, project, name).await;
    }
    if let Some(op) = name.strip_prefix("cache:") {
        if !catalog.ops(project).await?.iter().any(|o| o.name == op) {
            return Err(Error::NotFound(format!(
                "p.drop({name:?}): no op {op:?} in fg.ops"
            )));
        }
        // The durable tombstone first: readers holding entries from before it ignore them.
        catalog
            .reserve_block(project, &format!("tombstone:{op}"), 1)
            .await?;
        let Some(head) = head_opt(tables, name).await? else {
            return Ok(DropPlan {
                batches: Vec::new(),
                action: DropAction::None,
            });
        };
        let mut b = CommitBatch::new(name, VersionKind::Drop, Vec::new());
        b.deletes = every_row(&head);
        let batches = if b.deletes.is_empty() {
            Vec::new()
        } else {
            vec![b]
        };
        return Ok(DropPlan {
            batches,
            action: DropAction::None,
        });
    }
    let table_rows = catalog.tables(project).await?;
    let views = catalog.views(project).await?;
    if !table_rows.iter().any(|t| t.name == name) && !views.iter().any(|v| v.name == name) {
        return Err(Error::NotFound(format!(
            "p.drop({name:?}): no table or view of that name in the current definitions (fg.tables)"
        )));
    }
    // Tables it writes into as a writer (`_source = name`).
    let mut written = Vec::new();
    for t in &table_rows {
        if catalog
            .sources(project, &t.name)
            .await?
            .iter()
            .any(|s| s.name == name)
        {
            written.push(t.name.clone());
        }
    }
    // Readers other than as a writer: views whose SQL reads it AND live op recipes reading it.
    let reads =
        |sql: &str| crate::sql::engine::table_data(sql).is_ok_and(|t| t.iter().any(|t| t == name));
    let mut readers: BTreeSet<String> = views
        .iter()
        .filter(|v| v.name != name && reads(&v.sql))
        .map(|v| v.name.clone())
        .collect();
    let recipes = catalog.recipes(project).await?;
    let drops = catalog.drops(project).await?;
    let mut graph_cache: HashMap<String, Option<fg_protocol::GraphSpec>> = HashMap::new();
    for r in latest_recipes(&recipes).into_values().filter(|r| {
        !r.removed()
            && r.table_name != name
            && drops.get(&r.table_name).is_none_or(|d| *d < r.defined)
    }) {
        let Some(job) = &r.job else { continue };
        if !graph_cache.contains_key(job) {
            let parsed = catalog
                .job_graph(project, job)
                .await?
                .and_then(|g| serde_json::from_str::<fg_protocol::GraphSpec>(&g).ok());
            graph_cache.insert(job.clone(), parsed);
        }
        if let Some(Some(g)) = graph_cache.get(job)
            && recipe_reads_table(g, &r.table_name, &r.column, name)
        {
            readers.insert(format!("{}.{}", r.table_name, r.column));
        }
    }
    if !readers.is_empty() {
        let list: Vec<String> = readers.into_iter().collect();
        return Err(Error::Definition(format!(
            "p.drop({name:?}): {} read it; drop them or define them without it first",
            list.join(", ")
        )));
    }
    for job in catalog.running_jobs(project).await? {
        let Some(graph) = catalog.job_graph(project, &job.id).await? else {
            continue;
        };
        let uses = serde_json::from_str::<fg_protocol::GraphSpec>(&graph).is_ok_and(|g| {
            g.tables
                .iter()
                .any(|t| t.name == name || written.contains(&t.name))
        });
        if uses {
            return Err(Error::Definition(format!(
                "p.drop({name:?}): job {} uses it; cancel it or wait for it first",
                job.id
            )));
        }
    }
    let mut batches = Vec::new();
    for t in &written {
        let Some(head) = head_opt(tables, t).await? else {
            continue;
        };
        let deletes = resolve_deletes(
            &head,
            &[],
            &DeleteRows::Source(name.to_string()),
            None,
            &HashMap::new(),
        )
        .await?;
        if !deletes.is_empty() {
            let mut b = CommitBatch::new(t, VersionKind::Drop, Vec::new());
            b.deletes = deletes;
            batches.push(b);
        }
    }
    if head_opt(tables, name).await?.is_some() {
        let empty = Arc::new(arrow_schema::Schema::new(
            crate::tables::columns::system_fields(),
        ));
        batches.push(crate::tables::refs::overwrite(name, empty));
    }
    Ok(DropPlan {
        batches,
        action: DropAction::Table {
            name: name.to_string(),
            written,
        },
    })
}

/// `fg project rm` without a cluster (kept, `S/cache/history.rs:226-269`).
pub async fn remove_project(tables: &Tables, catalog: &Catalog, project: &str) -> Result<()> {
    let uri = tables.store().root.clone();
    let others: Vec<String> = catalog
        .projects()
        .await?
        .into_iter()
        .filter(|(n, store, _)| n != project && *store == uri)
        .map(|(n, _, _)| n)
        .collect();
    if !others.is_empty() {
        if catalog.tables(project).await?.is_empty() && catalog.jobs(project, 1).await?.is_empty() {
            let mut tx = catalog.begin().await?;
            tx.forget_project(project).await?;
            tx.commit().await?;
        }
        return Err(Error::NotFound(format!(
            "fg project rm {project}: the store {uri} is the store of {}, not of {project}",
            others.join(", ")
        )));
    }
    let jobs = catalog.jobs(project, usize::MAX).await?;
    let active: Vec<String> = jobs
        .into_iter()
        .filter(|j| matches!(j.status.as_str(), "queued" | "running"))
        .map(|j| j.id)
        .collect();
    if !active.is_empty() {
        let verb = if active.len() == 1 { "is" } else { "are" };
        return Err(Error::Definition(format!(
            "fg project rm {project}: {} {verb} queued or running; cancel first",
            active.join(", ")
        )));
    }
    for name in dataset_names(catalog, project).await? {
        if let Some(s) = tables.store_of(&name)? {
            s.delete_tree(&tables.rel(&name)).await?;
        }
    }
    let mut tx = catalog.begin().await?;
    tx.forget_project(project).await?;
    tx.commit().await?;
    tables.store().delete_tree("").await
}

// ---- private

/// Finished, unpinned jobs that ended before `now − keep`, not collected yet, from which no
/// current definition comes.
async fn collected_jobs(
    catalog: &Catalog,
    project: &str,
    now: SystemTime,
    keep: Duration,
) -> Result<Vec<String>> {
    let cutoff = micros(now.checked_sub(keep).unwrap_or(UNIX_EPOCH));
    let collected = catalog.collected(project).await?;
    let recipes = catalog.recipes(project).await?;
    let tables = catalog.tables(project).await?;
    let drops = catalog.drops(project).await?;
    let mut defining: BTreeSet<String> = latest_recipes(&recipes)
        .values()
        .filter(|r| !r.removed() && drops.get(&r.table_name).is_none_or(|d| *d < r.defined))
        .filter_map(|r| r.job.clone())
        .collect();
    for t in &tables {
        if drops.get(&t.name).is_some_and(|d| *d >= t.created) {
            continue;
        }
        defining.extend(
            catalog
                .sources(project, &t.name)
                .await?
                .into_iter()
                .filter_map(|s| s.job),
        );
    }
    let done = |j: &JobRow| {
        !matches!(j.status.as_str(), "queued" | "running")
            && !j.pinned
            && j.finished.unwrap_or(j.submitted) < cutoff
    };
    let jobs = catalog.jobs(project, usize::MAX).await?;
    Ok(jobs
        .into_iter()
        .filter(|j| done(j) && !collected.contains_key(&j.id) && !defining.contains(&j.id))
        .map(|j| j.id)
        .collect())
}

/// True when `column` of `table` in `graph` is produced by a call node whose arguments
/// read `target` (table or column on `target`).
fn recipe_reads_table(
    graph: &fg_protocol::GraphSpec,
    table: &str,
    column: &str,
    target: &str,
) -> bool {
    let Some(t) = graph.tables.iter().find(|t| t.name == table) else {
        return false;
    };
    let Some(col) = t.columns.iter().find(|c| c.name == column) else {
        return false;
    };
    let Some(node) = graph.nodes.iter().find(|n| n.id == col.node) else {
        return false;
    };
    match &node.kind {
        fg_protocol::NodeKind::Call { args, .. } => args.iter().any(|a| match &a.value {
            fg_protocol::ArgValue::Rows { table }
            | fg_protocol::ArgValue::Column { table, .. }
            | fg_protocol::ArgValue::Stream { table, .. } => table == target,
            _ => false,
        }),
        fg_protocol::NodeKind::View { inputs, .. } => inputs.iter().any(|i| i == target),
        _ => false,
    }
}

/// The versions older than `now - keep` that no tag or spared reader names, never the latest.
fn removable_versions_from(
    rows: &[VersionRow],
    tagged: &BTreeSet<u64>,
    now: SystemTime,
    keep: Duration,
) -> Vec<VersionRow> {
    let cutoff = micros(now.checked_sub(keep).unwrap_or(UNIX_EPOCH));
    let latest = rows.iter().map(|r| r.version).max().unwrap_or(0);
    rows.iter()
        .filter(|r| r.version != latest && r.time <= cutoff && !tagged.contains(&r.version))
        .cloned()
        .collect()
}

struct TableLiveFiles {
    data: KeySet,
    deletions: KeySet,
    records: KeySet,
    idbloom: KeySet,
    index_segments: BTreeSet<String>,
}

/// Collects every file referenced by `head` and EVERY kept version in `kept_versions`
/// (both tagged and untagged versions still within the retention window), plus live blob
/// hashes across all kept versions. Inspecting actual kept manifests ensures GC never
/// deletes a file referenced by any kept version even if earlier versions were forgotten.
#[allow(clippy::too_many_arguments)]
async fn collect_table_live_files(
    tables: &Tables,
    store: &Store,
    table: &str,
    head: &Head,
    all_versions: &[VersionRow],
    kept_versions: &BTreeSet<u64>,
    live_blobs: &mut KeySet,
    live_cells: &mut Vec<StoredKey>,
) -> Result<TableLiveFiles> {
    let mut data = KeySet::new(KEYSET_CAP);
    let mut deletions = KeySet::new(KEYSET_CAP);
    let mut records = KeySet::new(KEYSET_CAP);
    let mut idbloom = KeySet::new(KEYSET_CAP);
    let mut index_segments = BTreeSet::new();
    // Deduplicate identical Lance fragments across `head` and all kept versions: an immutable
    // fragment with the same `(id, data_files, deletion_file_id)` holds the exact same live rows
    // in every version that references it, so scanning it once avoids O(kept_versions * table_rows).
    let mut seen_blob_frags: HashSet<FragSig> = HashSet::new();
    let mut seen_cell_frags: HashSet<FragSig> = HashSet::new();

    fn add_manifest(
        m: &lance_table::format::Manifest,
        props: &BTreeMap<String, String>,
        data: &mut KeySet,
        deletions: &mut KeySet,
        records: &mut KeySet,
    ) -> Result<()> {
        for f in m.fragments.iter() {
            for d in &f.files {
                data.push(file_key(&d.path))?;
            }
            if let Some(df) = &f.deletion_file {
                let rel = lance_table::io::deletion::relative_deletion_file_path(f.id, df);
                deletions.push(file_key(&rel))?;
            }
        }
        if let Some(rec) = props.get("fg.records") {
            records.push(file_key(rec))?;
        }
        Ok(())
    }

    // 1. Head manifest, indices and blobs.
    let head_props = (!head.manifest.is_empty())
        .then(|| crate::tables::open::decode_manifest_file(&head.manifest).ok())
        .flatten()
        .map(|(_, p)| p)
        .unwrap_or_default();
    add_manifest(
        head.dataset.manifest(),
        &head_props,
        &mut data,
        &mut deletions,
        &mut records,
    )?;
    for idx in head.dataset.load_indices().await.map_err(lance_err)?.iter() {
        let seg = idx.uuid.to_string();
        idbloom.push(file_key(&format!("{seg}.bin")))?;
        index_segments.insert(seg);
    }
    if table != "blobs.lance" {
        let head_frags = head.dataset.fragments();
        if !crate::blobs::blob_columns(&head.schema).is_empty() {
            crate::blobs::blobs_of_fragments(
                &head.dataset,
                head_frags.as_ref().clone(),
                live_blobs,
            )
            .await?;
            seen_blob_frags.extend(head_frags.iter().map(frag_sig));
        }
        if !table.starts_with("cache:") && !cell_key_columns(&head.dataset.schema()).is_empty() {
            cell_keys_of_fragments(&head.dataset, head_frags.as_ref().clone(), live_cells).await?;
            seen_cell_frags.extend(head_frags.iter().map(frag_sig));
        }
    }

    // 2. Walk every OTHER kept version's manifest in bounded parallel batches to guarantee exact
    //    data/deletion/index/record/blob liveness across all kept (tagged + in-window) versions.
    let sizes: HashMap<u64, u64> = all_versions
        .iter()
        .map(|v| (v.version, v.manifest_size))
        .collect();
    let rel = tables.rel(table);
    let base = store.path(&rel);
    let other_versions: Vec<(u64, u64)> = kept_versions
        .iter()
        .copied()
        .filter(|&v| v != head.version)
        .map(|v| (v, sizes.get(&v).copied().unwrap_or(0)))
        .collect();
    let fetched: Vec<(u64, u64, Option<bytes::Bytes>)> = futures::stream::iter(other_versions)
        .map(|(v, sz)| {
            let mpath = ManifestNamingScheme::V2.manifest_path(&base, v);
            async move {
                let mbytes = if sz > 0 {
                    store.get_range(&mpath, 0..sz).await.ok()
                } else {
                    crate::tables::open::get_whole(store, &mpath).await.ok().flatten()
                };
                (v, sz, mbytes)
            }
        })
        .buffer_unordered(GC_MANIFEST_CONCURRENCY)
        .collect()
        .await;
    let mut unreadable = BTreeSet::new();
    for (v, sz, mbytes) in fetched {
        let mut decoded_ok = false;
        let mut need_blobs = table != "blobs.lance";
        let mut need_cells = table != "blobs.lance" && !table.starts_with("cache:");
        if let Some(bytes) = mbytes
            && let Ok((m, props)) = crate::tables::open::decode_manifest_file(&bytes)
        {
            decoded_ok = true;
            add_manifest(&m, &props, &mut data, &mut deletions, &mut records)?;
            for seg in crate::tables::open::decode_manifest_indices(&bytes, &m) {
                idbloom.push(file_key(&format!("{seg}.bin")))?;
                index_segments.insert(seg);
            }
            if need_blobs {
                let arrow_schema = crate::tables::open::arrow_schema(&m.schema);
                need_blobs = !crate::blobs::blob_columns(&arrow_schema).is_empty()
                    && m.fragments
                        .iter()
                        .any(|f| !seen_blob_frags.contains(&frag_sig(f)));
            }
            if need_cells {
                need_cells = !cell_key_columns(&m.schema).is_empty()
                    && m.fragments
                        .iter()
                        .any(|f| !seen_cell_frags.contains(&frag_sig(f)));
            }
        } else {
            unreadable.insert(v);
        }
        // Only open the historical Dataset when we still need its index list or have unseen
        // blob/cell fragments to scan — avoids re-opening and re-scanning unchanged fragments.
        if !decoded_ok || need_blobs || need_cells {
            if let Ok(ds) = tables.at(table, v, sz).await {
                if !decoded_ok
                    && let Ok(idxs) = ds.load_indices().await
                {
                    for idx in idxs.iter() {
                        let seg = idx.uuid.to_string();
                        idbloom.push(file_key(&format!("{seg}.bin")))?;
                        index_segments.insert(seg);
                    }
                }
                if need_blobs && !crate::blobs::blob_columns(&Schema::from(ds.schema())).is_empty() {
                    let unseen: Vec<lance_table::format::Fragment> = ds
                        .fragments()
                        .iter()
                        .filter(|f| !seen_blob_frags.contains(&frag_sig(f)))
                        .cloned()
                        .collect();
                    if !unseen.is_empty() {
                        crate::blobs::blobs_of_fragments(&ds, unseen.clone(), live_blobs).await?;
                        seen_blob_frags.extend(unseen.iter().map(frag_sig));
                    }
                }
                if need_cells && !cell_key_columns(ds.schema()).is_empty() {
                    let unseen: Vec<lance_table::format::Fragment> = ds
                        .fragments()
                        .iter()
                        .filter(|f| !seen_cell_frags.contains(&frag_sig(f)))
                        .cloned()
                        .collect();
                    if !unseen.is_empty() {
                        cell_keys_of_fragments(&ds, unseen.clone(), live_cells).await?;
                        seen_cell_frags.extend(unseen.iter().map(frag_sig));
                    }
                }
            }
        }
    }

    // 3. Fallback to catalog `table_versions` deltas ONLY for kept versions whose manifest
    //    could not be read (avoids pinning files removed by rewrites whose delta omitted them).
    if !unreadable.is_empty() {
        let mut added: HashMap<Key, (u64, bool)> = HashMap::new();
        for v in all_versions {
            for f in &v.files.added {
                added.insert(file_key(f), (v.version, f.contains("_deletions/")));
            }
            for f in &v.files.removed {
                let k = file_key(f);
                let (from, is_del) = added.remove(&k).unwrap_or((0, f.contains("_deletions/")));
                if unreadable.range(from..v.version).next().is_some() {
                    if is_del {
                        deletions.push(k)?;
                    } else {
                        data.push(k)?;
                    }
                }
            }
        }
        for (k, (from, is_del)) in added {
            if unreadable.range(from..).next().is_some() {
                if is_del {
                    deletions.push(k)?;
                } else {
                    data.push(k)?;
                }
            }
        }
    }

    Ok(TableLiveFiles {
        data,
        deletions,
        records,
        idbloom,
        index_segments,
    })
}

/// Sweeps `_indices/<segment>/...` objects whose `<segment>` directory is not in `live_segments`
/// and whose object is older than `older_than`.
async fn sweep_indices(
    store: &Store,
    prefix: &Path,
    live_segments: &BTreeSet<String>,
    older_than: SystemTime,
) -> Result<Vec<(Key, Path, u64)>> {
    let cutoff = chrono::DateTime::<chrono::Utc>::from(older_than);
    let pfx = prefix.as_ref().trim_end_matches('/');
    let listed = store.list(prefix).await?;
    let mut out = Vec::new();
    for o in listed {
        if o.last_modified > cutoff {
            continue;
        }
        let tail = o
            .location
            .as_ref()
            .strip_prefix(pfx)
            .unwrap_or("")
            .trim_start_matches('/');
        let seg = tail.split('/').next().unwrap_or("");
        if !seg.is_empty() && !live_segments.contains(seg) {
            out.push((file_key(o.location.as_ref()), o.location, o.size));
        }
    }
    Ok(out)
}

/// One LIST of `prefix`: the files older than `older_than` that `named` lacks, with their
/// sizes. The live check and the deletes come after every prefix is listed.
// plan gap: returns the candidates instead of deleting (the live `KeySet` can be read once
// per run, by consuming it), so the signature has no `live` and returns them.
async fn sweep_prefix(
    store: &Store,
    prefix: &Path,
    named: KeySet,
    older_than: SystemTime,
) -> Result<Vec<(Key, Path, u64)>> {
    let cutoff = chrono::DateTime::<chrono::Utc>::from(older_than);
    let listed = store
        .list(prefix)
        .await?
        .into_iter()
        .filter(|o| o.last_modified <= cutoff);
    let mut old: HashMap<Key, (Path, u64)> = listed
        .map(|o| (file_key(o.location.as_ref()), (o.location, o.size)))
        .collect();
    let mut candidates = KeySet::new(KEYSET_CAP);
    candidates.extend(old.keys().copied())?;
    Ok(missing_from(candidates, named)?
        .into_iter()
        .filter_map(|k| old.remove(&k).map(|(p, n)| (k, p, n)))
        .collect())
}

/// The key of a file for set membership: `Key::of` its name after the last `/`, so a path
/// relative to `data/`, to the table or to the root gives one key (names are UUIDs).
/// plan gap: the one key of a data file in gc's sets: the hash of its name after the last
/// '/', so a bare name, a table-relative and a full path give the same key. `pub` so that
/// `Publisher::live_files` builds `Collect.live_files` with it; any other key spares nothing.
pub fn file_key(path: &str) -> Key {
    Key::of(path.rsplit('/').next().unwrap_or(path).as_bytes())
}

/// Unified GC pass for `cache:<op>`: prunes stale entries (key absent from `live_keys`) and
/// superseded duplicate entries (same `(__fg_key, __fg_index)` at a lower row address) in
/// closed fragments older than `older_than`, then rewrites fragments with deleted/pruned rows
/// (spec 5.25 rule 4) and compacts small closed fragments in one `CommitBatch` with no
/// deletion vectors left behind.
async fn gc_cache(
    tables: &Tables,
    op: &str,
    live_keys: &[StoredKey],
    open: &BTreeSet<u64>,
    older_than: SystemTime,
) -> Result<Option<(CommitBatch, u64)>> {
    use crate::tables::compact::{
        MAX_FILES, MAX_FRAGMENT_BYTES, MIN_FINAL_FRAGMENTS, MIN_FRAGMENT_ROWS, capped_target,
        deleted_rows, fragment_bytes, live_rows, merge_run, read_fragment, target_rows,
    };

    let name = format!("cache:{op}");
    let Some(head) = head_opt(tables, &name).await? else {
        return Ok(None);
    };
    let ds = &head.dataset;
    let frags = ds.manifest().fragments.as_ref();
    if frags.is_empty() {
        return Ok(None);
    }
    let store = tables.store_for(&name)?;
    let cutoff = chrono::DateTime::<chrono::Utc>::from(older_than);
    let listed = store
        .list(&store.path(&format!("{}/data", tables.rel(&name))))
        .await?;
    let old_files: BTreeSet<String> = listed
        .into_iter()
        .filter(|o| o.last_modified <= cutoff)
        .filter_map(|o| o.location.filename().map(str::to_string))
        .collect();
    let is_old = |d: &lance_table::format::DataFile| {
        old_files.contains(d.path.rsplit('/').next().unwrap_or(&d.path))
    };
    let old: BTreeSet<u64> = frags
        .iter()
        .filter(|f| !open.contains(&f.id) && f.files.iter().all(is_old))
        .map(|f| f.id)
        .collect();

    let mut remove: HashMap<u64, HashSet<u32>> = HashMap::new();
    if !old.is_empty() {
        let has_idx = ds.schema().field(ENTRY_INDEX).is_some();
        let proj: Vec<&str> = if has_idx {
            vec![CACHE_KEY, ENTRY_INDEX]
        } else {
            vec![CACHE_KEY]
        };
        let mut s = ds.scan();
        s.project(&proj).map_err(lance_err)?;
        s.with_row_address();
        let mut stream = s.try_into_stream().await.map_err(lance_err)?;
        let mut seen: HashMap<(StoredKey, Option<u32>), u64> = HashMap::new();
        while let Some(b) = stream.try_next().await.map_err(lance_err)? {
            let (Some(keys), Some(addrs)) = (
                b.column_by_name(CACHE_KEY),
                b.column_by_name(lance_core::ROW_ADDR),
            ) else {
                continue;
            };
            let addrs = addrs.as_primitive::<arrow_array::types::UInt64Type>();
            let idx_col = has_idx
                .then(|| {
                    b.column_by_name(ENTRY_INDEX)
                        .and_then(|c| c.as_primitive_opt::<arrow_array::types::UInt32Type>())
                })
                .flatten();
            for i in 0..b.num_rows() {
                let addr = addrs.value(i);
                let fid = addr >> 32;
                let off = (addr & 0xFFFF_FFFF) as u32;
                let Some(k) = key_at(keys.as_ref(), i) else {
                    if old.contains(&fid) {
                        remove.entry(fid).or_default().insert(off);
                    }
                    continue;
                };
                if live_keys.binary_search(&k).is_err() {
                    if old.contains(&fid) {
                        remove.entry(fid).or_default().insert(off);
                    }
                    continue;
                }
                let idx = idx_col.and_then(|c| (!c.is_null(i)).then(|| c.value(i)));
                match seen.entry((k, idx)) {
                    std::collections::hash_map::Entry::Vacant(v) => {
                        v.insert(addr);
                    }
                    std::collections::hash_map::Entry::Occupied(mut o) => {
                        let prev = *o.get();
                        if addr > prev {
                            *o.get_mut() = addr;
                            let pfid = prev >> 32;
                            if old.contains(&pfid) {
                                remove
                                    .entry(pfid)
                                    .or_default()
                                    .insert((prev & 0xFFFF_FFFF) as u32);
                            }
                        } else if addr < prev && old.contains(&fid) {
                            remove.entry(fid).or_default().insert(off);
                        }
                    }
                }
            }
        }
    }
    let removed_entries: u64 = remove.values().map(|s| s.len() as u64).sum();

    let target = target_rows(&head);
    let mut drop_only: Vec<ReadFragment> = Vec::new();
    let mut dirty_large: Vec<Fragment> = Vec::new();
    let mut dirty_small: Vec<Fragment> = Vec::new();
    let mut clean_small: Vec<Fragment> = Vec::new();
    let mut surviving_of: HashMap<u64, (u64, u64)> = HashMap::new();

    for f in frags.iter().filter(|f| !open.contains(&f.id)) {
        let rem = remove.get(&f.id).map_or(0, HashSet::len) as u64;
        let del = deleted_rows(f);
        let live = live_rows(f);
        let surv = live.saturating_sub(rem);
        let phys = (f.physical_rows.unwrap_or(0) as u64).max(1);
        let fbytes = fragment_bytes(f);
        let est_bytes = ((fbytes as u128 * surv as u128) / phys as u128) as u64;
        let must = del > 0 || rem > 0 || f.files.len() > MAX_FILES;
        if surv == 0 {
            if del > 0 || rem > 0 || live == 0 {
                drop_only.push(read_fragment(f));
            }
            continue;
        }
        surviving_of.insert(f.id, (surv, est_bytes));
        let is_full = surv >= target || est_bytes >= MAX_FRAGMENT_BYTES;
        if must {
            if is_full {
                dirty_large.push(f.clone());
            } else {
                dirty_small.push(f.clone());
            }
        } else if !is_full {
            clean_small.push(f.clone());
        }
    }

    let mut rewrites: Vec<RewriteGroup> = Vec::new();
    if !drop_only.is_empty() {
        rewrites.push(RewriteGroup {
            old: drop_only,
            new: Vec::new(),
        });
    }
    for f in dirty_large {
        let (surv, est_bytes) = surviving_of[&f.id];
        let cap = capped_target(surv, est_bytes, target);
        rewrites.push(rewrite_cache_group(&store, &name, ds, &[f], &remove, cap).await?);
    }
    if open.is_empty() {
        let has_dirty = !dirty_small.is_empty();
        let mut pool = dirty_small;
        pool.extend(clean_small);
        let keep_parallel = !has_dirty
            && pool.len() <= MIN_FINAL_FRAGMENTS
            && pool.iter().all(|f| {
                let (s, b) = surviving_of[&f.id];
                s >= MIN_FRAGMENT_ROWS || b >= MAX_FRAGMENT_BYTES
            });
        if !keep_parallel && (has_dirty || pool.len() > 1) {
            let mut chunk: Vec<Fragment> = Vec::new();
            let (mut sum_rows, mut sum_bytes) = (0u64, 0u64);
            let is_dirty = |f: &Fragment| {
                deleted_rows(f) > 0 || remove.contains_key(&f.id) || f.files.len() > MAX_FILES
            };
            for f in pool {
                let (s, b) = surviving_of[&f.id];
                if !chunk.is_empty()
                    && (sum_rows + s > target || sum_bytes + b > MAX_FRAGMENT_BYTES)
                {
                    if chunk.len() > 1 || chunk.iter().any(is_dirty) {
                        let cap = capped_target(sum_rows, sum_bytes, target);
                        rewrites.push(
                            rewrite_cache_group(&store, &name, ds, &chunk, &remove, cap).await?,
                        );
                    }
                    chunk.clear();
                    sum_rows = 0;
                    sum_bytes = 0;
                }
                chunk.push(f);
                sum_rows += s;
                sum_bytes += b;
            }
            if !chunk.is_empty() && (chunk.len() > 1 || chunk.iter().any(is_dirty)) {
                let cap = capped_target(sum_rows, sum_bytes, target);
                rewrites.push(rewrite_cache_group(&store, &name, ds, &chunk, &remove, cap).await?);
            }
        }
    } else {
        for f in dirty_small {
            let (surv, est_bytes) = surviving_of[&f.id];
            let cap = capped_target(surv, est_bytes, target);
            rewrites.push(rewrite_cache_group(&store, &name, ds, &[f], &remove, cap).await?);
        }
        for p in merge_run(ds, &clean_small, target, false) {
            rewrites.push(crate::tables::compact::rewrite(&store, &name, p).await?);
        }
    }

    if rewrites.is_empty() {
        return Ok(None);
    }
    let mut b = CommitBatch::new(&name, VersionKind::Gc, Vec::new());
    b.rewrites = rewrites;
    Ok(Some((b, removed_entries)))
}

async fn rewrite_cache_group(
    store: &Store,
    table: &str,
    ds: &Dataset,
    frags: &[Fragment],
    remove: &HashMap<u64, HashSet<u32>>,
    cap: u64,
) -> Result<RewriteGroup> {
    use crate::tables::compact::{pieces, read_fragment};

    let old: Vec<ReadFragment> = frags.iter().map(read_fragment).collect();
    let schema = Schema::from(ds.schema());
    let names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
    let has_remove = frags.iter().any(|f| remove.contains_key(&f.id));
    let mut scan = ds.scan();
    scan.with_fragments(frags.to_vec());
    scan.project(&names).map_err(lance_err)?;
    scan.scan_in_order(true);
    if has_remove {
        scan.with_row_address();
    }
    let mut stream = scan.try_into_stream().await.map_err(lance_err)?;
    let mut batches: Vec<RecordBatch> = Vec::new();
    while let Some(b) = stream.try_next().await.map_err(lance_err)? {
        if has_remove {
            let Some(addrs) = b
                .column_by_name(lance_core::ROW_ADDR)
                .and_then(|c| c.as_primitive_opt::<arrow_array::types::UInt64Type>())
            else {
                continue;
            };
            let mask = BooleanArray::from(
                (0..b.num_rows())
                    .map(|i| {
                        let a = addrs.value(i);
                        !remove
                            .get(&(a >> 32))
                            .is_some_and(|s| s.contains(&((a & 0xFFFF_FFFF) as u32)))
                    })
                    .collect::<Vec<_>>(),
            );
            let keep_cols: Vec<usize> = b
                .schema()
                .fields()
                .iter()
                .enumerate()
                .filter(|(_, f)| f.name() != lance_core::ROW_ADDR)
                .map(|(i, _)| i)
                .collect();
            let projected = b.project(&keep_cols).map_err(Error::storage)?;
            let filtered =
                arrow::compute::filter_record_batch(&projected, &mask).map_err(Error::storage)?;
            if filtered.num_rows() > 0 {
                batches.push(filtered);
            }
        } else if b.num_rows() > 0 {
            batches.push(b);
        }
    }
    if batches.is_empty() {
        return Ok(RewriteGroup {
            old,
            new: Vec::new(),
        });
    }
    let rows = arrow::compute::concat_batches(&Arc::new(schema.clone()), &batches)
        .map_err(Error::storage)?;
    let mut new = Vec::new();
    let mut at = 0usize;
    for n in pieces(rows.num_rows() as u64, cap) {
        let n = (n as usize).min(rows.num_rows().saturating_sub(at));
        if n == 0 {
            break;
        }
        let (file, _) = crate::tables::write::write_fragment(
            store,
            table,
            &schema,
            fg_protocol::FragmentRef::Id(0),
            rows.slice(at, n),
        )
        .await?;
        new.push(file);
        at += n;
    }
    Ok(RewriteGroup { old, new })
}

/// `p.drop(job)`: refusals and system-row delete batches; catalog + tag cleanup deferred to
/// `DropPlan::finish` so nothing is mutated before Lance commits.
async fn drop_job(
    tables: &Tables,
    catalog: &Catalog,
    project: &str,
    job: &str,
) -> Result<DropPlan> {
    let Some(row) = catalog.job(project, job).await? else {
        return Err(Error::NotFound(format!(
            "p.drop({job:?}): no job of that id in fg.jobs"
        )));
    };
    if matches!(row.status.as_str(), "queued" | "running") {
        return Err(Error::Definition(format!(
            "p.drop({job:?}): the job is {}; cancel it first",
            row.status
        )));
    }
    let recipes = catalog.recipes(project).await?;
    let latest = catalog.last_versions(project).await?;
    let jobs = catalog.jobs(project, usize::MAX).await?;
    if let Some(why) = needed_jobs(catalog, project, &recipes, &latest, &jobs)
        .await?
        .get(job)
    {
        return Err(Error::Definition(format!(
            "p.drop({job:?}): {why}; drop that, or give it another definition and run it, first"
        )));
    }
    let tags = catalog.job_tables(project, job).await?;
    let (old_ops, old_recipes) =
        history_cleanup(catalog, project, &[job.to_string()], &recipes).await?;
    let batches = job_delete_batches(tables, &[job.to_string()]).await?;
    Ok(DropPlan {
        batches,
        action: DropAction::Job {
            job: job.to_string(),
            tags,
            old_ops,
            old_recipes,
        },
    })
}

/// Why each needed job is needed: a current definition or a table's latest version comes
/// from it (today's texts, `S/cache/history.rs:25-91`).
async fn needed_jobs(
    catalog: &Catalog,
    project: &str,
    recipes: &[RecipeRow],
    latest: &BTreeMap<String, u64>,
    jobs: &[JobRow],
) -> Result<BTreeMap<String, String>> {
    let mut why = BTreeMap::new();
    let tables = catalog.tables(project).await?;
    let views = catalog.views(project).await?;
    let drops = catalog.drops(project).await?;
    let live_names: BTreeSet<&str> = tables
        .iter()
        .filter(|t| drops.get(&t.name).is_none_or(|d| *d < t.created))
        .map(|t| t.name.as_str())
        .chain(
            views
                .iter()
                .filter(|v| !drops.contains_key(&v.name))
                .map(|v| v.name.as_str()),
        )
        .collect();
    for t in &tables {
        if !live_names.contains(t.name.as_str()) {
            continue;
        }
        for j in catalog
            .sources(project, &t.name)
            .await?
            .into_iter()
            .filter_map(|s| s.job)
        {
            why.entry(j)
                .or_insert_with(|| format!("the current definition of {} comes from it", t.name));
        }
    }
    for r in latest_recipes(recipes).values() {
        if r.removed() || drops.get(&r.table_name).is_some_and(|d| *d >= r.defined) {
            continue;
        }
        if let Some(j) = &r.job {
            why.entry(j.clone()).or_insert_with(|| {
                format!(
                    "it recorded the current recipe of {}.{}",
                    r.table_name, r.column
                )
            });
        }
    }
    for j in jobs {
        for (t, v) in table_versions_of(&j.outputs) {
            if !t.starts_with("cache:")
                && live_names.contains(t.as_str())
                && latest.get(&t) == Some(&v)
            {
                why.entry(j.id.clone())
                    .or_insert_with(|| format!("it wrote the latest version of {t}"));
            }
        }
    }
    Ok(why)
}

/// Computes the non-current ops and recipes only `jobs` recorded.
async fn history_cleanup(
    catalog: &Catalog,
    project: &str,
    jobs: &[String],
    recipes: &[RecipeRow],
) -> Result<(Vec<(String, String)>, Vec<(String, String, String)>)> {
    let gone: BTreeSet<&str> = jobs.iter().map(String::as_str).collect();
    let by_gone = |j: Option<&str>| j.is_some_and(|j| gone.contains(j));
    let ops = catalog.ops(project).await?;
    let current_op: HashMap<&str, &str> = ops
        .iter()
        .map(|o| (o.name.as_str(), o.op_key.as_str()))
        .collect();
    let old_ops: Vec<(String, String)> = ops
        .iter()
        .filter(|o| {
            current_op.get(o.name.as_str()) != Some(&o.op_key.as_str())
                && by_gone(o.defined_in_job.as_deref())
        })
        .map(|o| (o.name.clone(), o.op_key.clone()))
        .collect();
    let drops = catalog.drops(project).await?;
    let latest = latest_recipes(recipes);
    let current = |r: &RecipeRow| {
        !r.removed()
            && drops.get(&r.table_name).is_none_or(|d| *d < r.defined)
            && latest
                .get(&(r.table_name.as_str(), r.column.as_str()))
                .is_some_and(|l| std::ptr::eq(*l, r))
    };
    let old_recipes: Vec<(String, String, String)> = recipes
        .iter()
        .filter(|r| by_gone(r.job.as_deref()) && !current(r))
        .map(|r| (r.table_name.clone(), r.column.clone(), r.version.clone()))
        .collect();
    Ok((old_ops, old_recipes))
}

async fn job_delete_batches(tables: &Tables, jobs: &[String]) -> Result<Vec<CommitBatch>> {
    let mut batches = Vec::new();
    for t in JOB_ROWS {
        let Some(head) = head_opt(tables, t).await? else {
            continue;
        };
        let mut b = CommitBatch::new(t, VersionKind::Gc, Vec::new());
        for j in jobs {
            b.deletes.extend(
                resolve_deletes(
                    &head,
                    &[],
                    &DeleteRows::Job(j.clone()),
                    None,
                    &HashMap::new(),
                )
                .await?,
            );
        }
        if !b.deletes.is_empty() {
            batches.push(b);
        }
    }
    Ok(batches)
}

/// Removes the history of `jobs`: catalog rows (and the op and recipe versions only they
/// recorded that are not current), then a `DeleteRows::Job` batch per system table.
async fn forget_history(
    tables: &Tables,
    catalog: &Catalog,
    project: &str,
    jobs: &[String],
    recipes: &[RecipeRow],
) -> Result<Vec<CommitBatch>> {
    let (old_ops, old_recipes) = history_cleanup(catalog, project, jobs, recipes).await?;
    let mut tx = catalog.begin().await?;
    tx.forget_ops(project, &old_ops).await?;
    tx.forget_recipes(project, &old_recipes).await?;
    tx.forget_jobs(project, jobs).await?;
    tx.commit().await?;
    job_delete_batches(tables, jobs).await
}

/// The project's datasets: its tables and views, and an op cache per op name.
async fn dataset_names(catalog: &Catalog, project: &str) -> Result<Vec<String>> {
    let mut names: BTreeSet<String> = catalog
        .tables(project)
        .await?
        .into_iter()
        .map(|t| t.name)
        .collect();
    names.extend(
        catalog
            .views(project)
            .await?
            .into_iter()
            .filter(|v| v.stored)
            .map(|v| v.name),
    );
    names.extend(
        catalog
            .ops(project)
            .await?
            .into_iter()
            .map(|o| format!("cache:{}", o.name)),
    );
    // Dropped tables/views leave their Lance datasets (empty head + old versions) on disk
    // until retention reclaims them, so GC and `fg gc <dropped>` must still visit them.
    names.extend(catalog.drops(project).await?.into_keys());
    Ok(names.into_iter().collect())
}

/// Per (table, column) the latest recipe row (kept, `S/cache/history.rs:142`).
fn latest_recipes(recipes: &[RecipeRow]) -> BTreeMap<(&str, &str), &RecipeRow> {
    let mut latest: BTreeMap<(&str, &str), &RecipeRow> = BTreeMap::new();
    for r in recipes {
        let k = (r.table_name.as_str(), r.column.as_str());
        if latest.get(&k).is_none_or(|l| l.defined <= r.defined) {
            latest.insert(k, r);
        }
    }
    latest
}

/// (table, version) pairs of a JSON value: an object table → version (or
/// `{"version": v}`), or a list of `{"table", "version"}` entries (call cursors).
fn table_versions_of(json: &str) -> Vec<(String, u64)> {
    let v: serde_json::Value = serde_json::from_str(json).unwrap_or_default();
    let version = |e: &serde_json::Value| e.as_u64().or_else(|| e.get("version")?.as_u64());
    match &v {
        serde_json::Value::Object(m) => m
            .iter()
            .filter_map(|(t, e)| Some((t.clone(), version(e)?)))
            .collect(),
        serde_json::Value::Array(a) => a
            .iter()
            .filter_map(|e| {
                Some((
                    e.get("table")?.as_str()?.to_string(),
                    e.get("version")?.as_u64()?,
                ))
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// The tag names of a table: one LIST of `_refs/tags/`.
async fn list_tags(store: &Store, rel: &str) -> Result<Vec<String>> {
    let listed = store
        .list(&store.path(&format!("{rel}/_refs/tags")))
        .await?;
    Ok(listed
        .into_iter()
        .filter_map(|o| {
            o.location
                .filename()?
                .strip_suffix(".json")
                .map(str::to_string)
        })
        .collect())
}

type FragSig = (u64, Vec<String>, Option<u64>);

fn frag_sig(f: &lance_table::format::Fragment) -> FragSig {
    let files = f.files.iter().map(|d| d.path.clone()).collect();
    let del = f.deletion_file.as_ref().map(|d| d.id);
    (f.id, files, del)
}

fn cell_key_columns(schema: &lance::datatypes::Schema) -> Vec<String> {
    schema
        .fields
        .iter()
        .map(|f| f.name.clone())
        .filter(|n| n == crate::tables::columns::KEY_COLUMN || n.starts_with("__fg_key_"))
        .collect()
}

/// The keys of the computed cells of `fragments` in `ds` (`__fg_key` and `__fg_key_<c>` columns).
async fn cell_keys_of_fragments(
    ds: &Dataset,
    fragments: Vec<lance_table::format::Fragment>,
    out: &mut Vec<StoredKey>,
) -> Result<()> {
    if fragments.is_empty() {
        return Ok(());
    }
    let cols = cell_key_columns(ds.schema());
    if cols.is_empty() {
        return Ok(());
    }
    let mut s = ds.scan();
    s.with_fragments(fragments);
    s.project(&cols).map_err(lance_err)?;
    let mut stream = s.try_into_stream().await.map_err(lance_err)?;
    while let Some(b) = stream.try_next().await.map_err(lance_err)? {
        for c in b.columns() {
            out.extend((0..c.len()).filter_map(|i| key_at(c.as_ref(), i)));
        }
    }
    Ok(())
}

/// Every row of every fragment of the head, as deletes.
fn every_row(head: &Head) -> Vec<FragmentDeletes> {
    let rows = |f: &lance_table::format::Fragment| {
        Some((f.id, f.physical_rows? as u32)).filter(|(_, n)| *n > 0)
    };
    let frags = head.dataset.manifest().fragments.iter().filter_map(rows);
    frags
        .map(|(id, n)| FragmentDeletes {
            fragment: fg_protocol::FragmentRef::Id(id),
            offsets: (0..n).collect(),
        })
        .collect()
}

/// The head, or None when the dataset was never created.
async fn head_opt(tables: &Tables, name: &str) -> Result<Option<Head>> {
    match tables.head(name).await {
        Err(Error::NotFound(_)) => Ok(None),
        r => r.map(Some),
    }
}

fn micros(t: SystemTime) -> i64 {
    t.duration_since(UNIX_EPOCH).unwrap_or_default().as_micros() as i64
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
        assert_eq!(retention(None).unwrap(), DEFAULT_RETENTION);
    }

    #[tokio::test]
    async fn collect_table_live_files_dedups_unchanged_fragments_across_kept_versions() {
        use crate::commit::{CommitBatch, Committer};
        use crate::tables::write::write_fragment;
        use arrow::array::StringArray;
        use arrow_schema::{DataType, Field};
        use fg_protocol::FragmentRef;

        let dir = tempfile::tempdir().unwrap();
        let cache =
            crate::disk::BlockCache::open(&dir.path().join("cache"), 64 << 20).unwrap();
        let store = Arc::new(
            Store::open(dir.path().join("store").to_str().unwrap(), None, cache)
                .await
                .unwrap(),
        );
        let tables = Arc::new(Tables::new(store.clone()));
        let committer = Committer::new(tables.clone());
        let blob_field = Field::new("audio", DataType::Utf8, false)
            .with_metadata(HashMap::from([("fg.blob".to_string(), "1".to_string())]));
        let schema = Arc::new(Schema::new(vec![blob_field]));
        tables
            .declare("cache:demo", schema.clone(), crate::tables::TableKind::Cache)
            .await
            .unwrap();

        let mut expected = Vec::new();
        let mut kept = BTreeSet::new();
        for i in 1u32..=4 {
            let k = Key::of(&i.to_le_bytes());
            expected.push(k);
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(StringArray::from(vec![k.to_hex()]))],
            )
            .unwrap();
            let (f, _) = write_fragment(&store, "cache:demo", &schema, FragmentRef::Id(0), batch)
                .await
                .unwrap();
            let mut cb = CommitBatch::new("cache:demo", VersionKind::Job, vec![]);
            cb.appends.push(f);
            let v = committer.commit(cb, vec![]).await.unwrap();
            kept.insert(v);
        }

        let head = tables.head("cache:demo").await.unwrap();
        // Cap KeySet at 5: scanning 4 versions without dedup pushes 1+2+3+4 = 10 hashes (2 spills),
        // while deduplicating unchanged fragments pushes exactly 4 hashes (0 spills).
        let mut live_blobs = KeySet::new(5);
        let mut live_cells = Vec::new();
        collect_table_live_files(
            &tables,
            &store,
            "cache:demo",
            &head,
            &[],
            &kept,
            &mut live_blobs,
            &mut live_cells,
        )
        .await
        .unwrap();
        assert_eq!(
            live_blobs.runs(),
            0,
            "unchanged fragments must be scanned once across all kept versions"
        );
        let mut sorted = live_blobs.into_sorted().unwrap();
        let mut got = Vec::new();
        while let Some(k) = sorted.next_key().unwrap() {
            got.push(k);
        }
        expected.sort();
        assert_eq!(got, expected);
    }
}
