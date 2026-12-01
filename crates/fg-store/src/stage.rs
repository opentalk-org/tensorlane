//! A commit round's manifests, staged: built over the heads the round before it leaves (`Bases`),
//! written by plain PUT with no transaction file (`land`), then made visible in one catalog
//! transaction (`record`). `commit::commit_with` runs the three in turn; a pipelined round
//! (fg-coordinator `pipeline`) builds on the round before it while that one lands.

use crate::Ctx;
use crate::catalog::{Catalog, RoundRecord};
use crate::commit::{Change, retired_packs, step};
use crate::objstore::Store;
use crate::reconcile::CatalogEdit;
use crate::tables::FileKind;
use fg_model::config::Backoff;
use fg_model::ids::{FileId, TableId};
use fg_model::record::{File, Head};
use fg_model::{Error, Result};
use futures::future::try_join_all;
use lance::table::format::Manifest;
use lance_table::io::commit::{CommitError, CommitHandler, ManifestNamingScheme};
use object_store::path::Path;
use std::collections::BTreeMap;
use std::sync::Arc;

/// What a round builds a table's version on instead of its catalog head: the head the round before
/// it leaves (`Staged::bases`), whose manifest may not have landed yet.
#[derive(Clone, Debug)]
pub struct Base {
    pub head: Head,
    pub manifest: Arc<Manifest>,
    /// The table's live files at `head`.
    pub files: Vec<File>,
}

pub type Bases = BTreeMap<TableId, Base>;

/// A round built and not yet visible: `land` writes its manifests, then `record` moves every head
/// in one catalog transaction.
pub struct Staged {
    record: RoundRecord,
    tables: Vec<Table>,
    written: Vec<(TableId, Arc<Manifest>)>,
}

/// A changed table of a staged round: the manifest it built on, then its widened one and its own
/// (built, not yet written).
type Table = (TableId, Option<Arc<Manifest>>, [Option<Built>; 2]);

impl Staged {
    /// The heads this round leaves, for the next round to build on before this one lands; `before`
    /// are the bases this round built on.
    pub async fn bases(&self, catalog: &Catalog, before: &Bases) -> Result<Bases> {
        let mut out = Bases::new();
        let new = &self.record.advances[self.record.advances.len() - self.tables.len()..];
        for (a, (t, old, built)) in new.iter().zip(&self.tables) {
            let manifest = match &built[1] {
                Some(b) => Arc::new(b.0.clone()),
                None => old.clone().ok_or_else(|| Error::Invalid(format!("table {} has no head", t.0)))?,
            };
            let files = match (before.get(t), a.from) {
                (Some(b), _) => b.files.clone(),
                (None, Some(v)) => catalog.files(*t, v).await?,
                (None, None) => vec![],
            };
            let gone: std::collections::BTreeSet<FileId> =
                self.record.retired.iter().filter(|r| r.0 == *t).map(|r| r.1).collect();
            let live = files.into_iter().filter(|f| !gone.contains(&f.id) && !gone.contains(&f.fragment));
            let files = live.chain(a.files.iter().cloned()).collect();
            let head = Head { table_id: *t, version: a.to, lance: manifest.version };
            out.insert(*t, Base { head, manifest, files });
        }
        Ok(out)
    }

    /// Writes the round's manifests, in parallel; a retry overwrites those that landed.
    pub async fn land(&mut self, store: &Store) -> Result<()> {
        let built = self
            .tables
            .iter()
            .flat_map(|(t, _, b)| b.iter().enumerate().filter_map(|(i, b)| Some((*t, i, b.clone()?))));
        let write = |(t, i, b): (TableId, usize, Built)| async move {
            let m = crate::stage::write_manifest(store, &Path::from(store.table_path(t)), b).await?;
            Ok::<_, Error>((i == 1).then(|| (t, Arc::new(m))))
        };
        self.written = try_join_all(built.map(write)).await?.into_iter().flatten().collect();
        Ok(())
    }

    /// Moves every head the round advances in one catalog transaction, once `land` wrote them.
    pub async fn record(self, store: &Store, catalog: &Catalog) -> Result<()> {
        catalog.commit(&self.record).await?;
        self.written.into_iter().for_each(|(t, m)| store.committed(t, m));
        Ok(())
    }
}

/// `commit_with` up to its manifests, built over `bases` (else the catalog heads), not written.
pub async fn stage(
    store: &Store,
    catalog: &Catalog,
    round: &[Change],
    record: RoundRecord,
    bases: &Bases,
) -> Result<Staged> {
    retired_packs(catalog, &record).await?;
    let has_head =
        async |t: TableId| Ok::<_, Error>(bases.contains_key(&t) || catalog.head_row(t).await?.is_some());
    let retired =
        |t: TableId| record.retired.iter().filter(move |r| r.0 == t).map(|r| r.1).collect::<Vec<_>>();
    // A table the round only edits in the catalog gets a metadata-only version, once it has data.
    let mut round = round.to_vec();
    for t in record.edits.iter().map(|e| e.0).collect::<std::collections::BTreeSet<_>>() {
        if !round.iter().any(|c| c.table == t) && has_head(t).await? {
            round.push(Change { table: t, files: vec![], deletes: vec![], job: None });
        }
    }
    // The edits of a table the round changes only by cell runs ride a manifest the round writes
    // anyway (O-D1), so that table keeps its Lance version.
    let data = |c: &Change| c.files.iter().any(|f| f.kind == FileKind::Fragment) || !c.deletes.is_empty();
    let mut fresh = std::collections::BTreeSet::new();
    for c in &round {
        if !has_head(c.table).await? {
            fresh.insert(c.table);
        }
    }
    let host = round.iter().find(|c| data(c) || fresh.contains(&c.table)).map(|c| c.table);
    let rides = |t: TableId| {
        host.is_some_and(|h| h != t) && round.iter().any(|c| c.table == t && !data(c)) && !fresh.contains(&t)
    };
    let edits = |t: TableId| {
        let held = |e: &&(TableId, CatalogEdit)| match host == Some(t) {
            true => e.0 == t || rides(e.0),
            false => e.0 == t && !rides(t),
        };
        record.edits.iter().filter(held).cloned().collect::<Vec<_>>()
    };
    let writes = |c: &Change| data(c) || fresh.contains(&c.table) || !edits(c.table).is_empty();
    let tags = |c: &Change| Some((record.round, c.job, round.iter().filter(|c| writes(c)).count()));
    let base = |t: TableId| bases.get(&t);
    let steps = round
        .iter()
        .map(|c| step(store, catalog, c, retired(c.table), (tags(c), edits(c.table)), base(c.table)));
    let steps = try_join_all(steps).await?;
    let mut staged = Staged { record, tables: vec![], written: vec![] };
    for (advance, old, built, gone) in steps {
        for b in built.iter().flatten().filter(|b| crate::gc::names_deletion_files(&b.0)) {
            staged.record.counters.push((crate::gc::deletion_counter(advance.table), b.0.version + 1));
        }
        staged.record.retired.extend(gone.into_iter().map(|f| (advance.table, f)));
        staged.tables.push((advance.table, old, built));
        staged.record.advances.push(advance);
    }
    Ok(staged)
}

/// The `fg.round`, `fg.job` and `fg.tables` keys of a manifest (snapshot reconcile reads them):
/// the round, its job and how many tables it wrote manifests for. `None` drops them. The round's
/// catalog edits of the table, and of the tables it changes only by cell runs (`edits`, each with
/// its table), go in `fg.catalog`, so reconcile can replay them.
pub(crate) type Tags = Option<(u64, Option<fg_model::ids::JobId>, usize)>;

/// Writes the manifest of `tx` over `current` by plain PUT, with no transaction file.
pub(crate) async fn put_manifest(
    store: &Store,
    base: &Path,
    tx: lance::dataset::transaction::Transaction,
    current: Option<&Manifest>,
    tags: Tags,
    edits: &[(TableId, crate::reconcile::CatalogEdit)],
) -> Result<Manifest> {
    write_manifest(store, base, build_manifest(tx, current, tags, edits)?).await
}

/// A manifest built and not yet written, with its indices.
pub(crate) type Built = (Manifest, Vec<lance_table::format::IndexMetadata>);

/// The manifest of `tx` over `current`, tagged (`put_manifest`), not yet written.
pub(crate) fn build_manifest(
    tx: lance::dataset::transaction::Transaction,
    current: Option<&Manifest>,
    tags: Tags,
    edits: &[(TableId, crate::reconcile::CatalogEdit)],
) -> Result<Built> {
    let config = lance::table::format::ManifestBuildConfig::new().with_disable_transaction_file(true);
    let ids: Vec<u64> = match &tx.operation {
        lance::dataset::transaction::Operation::Overwrite { fragments, .. } => {
            fragments.iter().map(|f| f.id).collect()
        }
        _ => vec![],
    };
    let (mut manifest, indices) = tx.build_manifest(current, vec![], "", &config).ctx("manifest")?;
    if !ids.is_empty() {
        // An overwrite renumbers its fragments; a first version keeps the ids we assigned.
        let fragments = Arc::make_mut(&mut manifest.fragments);
        fragments.iter_mut().zip(ids).for_each(|(f, id)| f.id = id);
        manifest.update_max_fragment_id();
    }
    let meta = &mut manifest.table_metadata;
    meta.retain(|k, _| !["fg.round", "fg.job", "fg.tables", "fg.catalog"].contains(&k.as_str()));
    if let Some((round, job, tables)) = tags {
        meta.insert("fg.round".into(), round.to_string());
        meta.insert("fg.tables".into(), tables.to_string());
        job.into_iter().for_each(|j| drop(meta.insert("fg.job".into(), j.to_string())));
    }
    if !edits.is_empty() {
        meta.insert("fg.catalog".into(), serde_json::to_string(edits).expect("edits serialize"));
    }
    Ok((manifest, indices))
}

tokio::task_local! {
    /// The PUTs a `deferring` edit started and its round has not yet awaited (`landed`).
    static DEFERRED: Arc<std::sync::Mutex<Vec<tokio::task::JoinHandle<Result<()>>>>>;
}

/// Files within this size an edit uploads in the background, at most `IN_FLIGHT` at once.
const DEFERRED_BYTES: usize = 1 << 20;
const IN_FLIGHT: usize = 16;

/// Runs the edit `f` with its small files' PUTs started in the background and their bytes held for
/// reads: its round awaits them beside its manifests (`landed`), so a fragment and the manifest
/// naming it upload in parallel (requests.md D11; restore HEADs the files it adopts).
pub async fn deferring<F: Future>(f: F) -> F::Output {
    DEFERRED.scope(Arc::default(), f).await
}

/// Inside `deferring`, starts the PUT of `bytes` to `path` and holds them for reads; `false`
/// outside one or for a larger file, which the caller PUTs itself.
pub(crate) async fn defer(store: &Store, path: &Path, bytes: &bytes::Bytes) -> Result<bool> {
    let Ok(puts) = DEFERRED.try_with(Arc::clone) else { return Ok(false) };
    if bytes.len() > DEFERRED_BYTES {
        return Ok(false);
    }
    let oldest = {
        let mut puts = puts.lock().unwrap();
        (puts.len() >= IN_FLIGHT).then(|| puts.remove(0))
    };
    if let Some(put) = oldest {
        put.await.map_err(|e| Error::Failed(format!("upload: {e}")))??;
    }
    store.local.hold(path, bytes.clone());
    let (store, path, bytes) = (store.clone(), path.clone(), bytes.clone());
    puts.lock().unwrap().push(tokio::spawn(async move {
        let done = store.put(&path, bytes).await;
        store.local.landed(&path);
        done
    }));
    Ok(true)
}

/// Waits for the PUTs the current `deferring` edit started; none outside one.
pub async fn landed() -> Result<()> {
    let puts = DEFERRED.try_with(|p| std::mem::take(&mut *p.lock().unwrap())).unwrap_or_default();
    let done = try_join_all(puts).await.map_err(|e| Error::Failed(format!("upload: {e}")))?;
    done.into_iter().collect()
}

/// How long a store write waits out an unavailable store, from its first attempt, its client's
/// own retries included, plus at most one attempt (`ATTEMPT`) in flight (docs/contract/errors.md).
/// A round holds the commit pipeline, so it fails after this rather than hold every later round.
pub const OUTAGE: Backoff = Backoff {
    first: std::time::Duration::from_millis(100),
    cap: std::time::Duration::from_secs(5),
    deadline: std::time::Duration::from_secs(15),
};

/// The longest one attempt of a write runs: a request that hangs is cut here.
const ATTEMPT: std::time::Duration = std::time::Duration::from_secs(5);

/// Runs `f` until it succeeds, fails for good, or the schedule's deadline passes.
pub(crate) async fn retry<T, F>(b: &Backoff, mut f: impl FnMut() -> F) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    let start = tokio::time::Instant::now();
    let mut n = 0;
    loop {
        match f().await {
            Err(Error::Transient(e)) => match b.wait(n, start.elapsed()) {
                Some(wait) => tokio::time::sleep(wait).await,
                None => return Err(Error::Transient(e)),
            },
            done => return done,
        }
        n += 1;
    }
}

impl Store {
    /// Runs the write `f` through an outage, within `OUTAGE` and one `ATTEMPT`. One that outlasts
    /// it marks the store lost: while lost, a write gets one attempt, so the writes after it (a
    /// failed job's records) fail at once rather than wait out an outage each; one that lands ends it.
    pub(crate) async fn outage<T, F: Future<Output = Result<T>>>(&self, f: impl FnMut() -> F) -> Result<T> {
        use std::sync::atomic::Ordering::Relaxed;
        let (b, within) = match self.lost.load(Relaxed) {
            true => (Backoff { deadline: std::time::Duration::ZERO, ..OUTAGE }, ATTEMPT),
            false => (OUTAGE, OUTAGE.deadline + ATTEMPT),
        };
        let silent = Error::Transient(format!("the store answered nothing within {within:?}"));
        let done = tokio::time::timeout(within, retry(&b, f)).await.unwrap_or(Err(silent));
        match &done {
            Ok(_) => self.lost.store(false, Relaxed),
            Err(Error::Transient(_)) => self.lost.store(true, Relaxed),
            Err(_) => {}
        }
        done
    }
}

/// An S3 store whose client retries a request for about a second and waits 2 s for a connection:
/// `OUTAGE` bounds the whole write, so the client's own schedule (up to 3 minutes) never runs on
/// top of it. The request timeout stays 30 s, as a 16 MiB part may need it.
pub(crate) fn s3(
    url: &url::Url,
    options: impl Iterator<Item = (String, String)>,
) -> Result<Box<dyn object_store::ObjectStore>> {
    use object_store::aws::AmazonS3Builder;
    let set = |b: AmazonS3Builder, (k, v): (String, String)| match k.to_ascii_lowercase().parse() {
        Ok(k) => b.with_config(k, v),
        Err(_) => b,
    };
    let config = object_store::RetryConfig {
        max_retries: 3,
        retry_timeout: std::time::Duration::from_secs(1),
        ..Default::default()
    };
    let options = std::iter::once(("connect_timeout".to_owned(), "2s".to_owned())).chain(options);
    let s3 = options.fold(AmazonS3Builder::new().with_url(url.to_string()), set).with_retry(config);
    Ok(Box::new(s3.build().map_err(crate::objstore::store_error)?))
}

/// Writes a built manifest by plain PUT, retried through store outages; a retry overwrites it.
pub(crate) async fn write_manifest(store: &Store, base: &Path, built: Built) -> Result<Manifest> {
    let put = async || {
        let (mut manifest, indices) = built.clone();
        let put = lance_table::io::commit::UnsafeCommitHandler.commit(
            &mut manifest,
            Some(indices),
            base,
            store.lance(),
            lance_table::io::commit::write_manifest_file_to_path,
            ManifestNamingScheme::V2,
            None,
        );
        match put.await {
            Ok(_) => Ok(manifest),
            Err(CommitError::OtherError(e)) if unavailable(&e) => {
                Err(Error::Transient(format!("manifest: {e}")))
            }
            Err(e) => Err(Error::Failed(format!("manifest: {e:?}"))),
        }
    };
    let gave_up = |e| match e {
        Error::Transient(e) => Error::Failed(e), // the outage outlasted `OUTAGE`: the round fails for good
        e => e,
    };
    store.outage(put).await.map_err(gave_up)
}

/// Whether `e` comes from a store that was unavailable (`objstore::store_error`'s transient kind).
fn unavailable(e: &(dyn std::error::Error + 'static)) -> bool {
    let mut at = Some(e);
    while let Some(e) = at {
        let inner = e
            .downcast_ref::<std::io::Error>()
            .and_then(|io| io.get_ref())
            .map(|i| i as &(dyn std::error::Error + 'static));
        if let Some(o) = inner.unwrap_or(e).downcast_ref::<object_store::Error>() {
            return matches!(o, object_store::Error::Generic { .. });
        }
        at = inner.and_then(|i| i.source()).or_else(|| e.source());
    }
    false
}
