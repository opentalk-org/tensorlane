//! Staged commit-round manifests (`Bases`), plain PUT (`land`), catalog commit (`record`), deferred PUTs, and outage retry.

use crate::Ctx;
use crate::catalog::{Catalog, RoundRecord};
use crate::commit::{Change, retired_packs, step};
use crate::objstore::Store;
use crate::reconcile::CatalogEdit;
use crate::tables::FileKind;
use fg_model::config::Backoff;
use fg_model::ids::{FileId, JobId, TableId};
use fg_model::record::{File, Head};
use fg_model::{Error, Result};
use futures::future::try_join_all;
use lance::dataset::transaction::Transaction;
use lance::table::format::Manifest;
use lance_table::io::commit::{CommitError, CommitHandler, ManifestNamingScheme};
use object_store::path::Path;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct Base {
    pub head: Head,
    pub manifest: Arc<Manifest>,
    pub files: Vec<File>,
}

pub type Bases = BTreeMap<TableId, Base>;

pub struct Staged {
    record: RoundRecord,
    tables: Vec<Table>,
    written: Vec<(TableId, Arc<Manifest>)>,
}

type Table = (TableId, Option<Arc<Manifest>>, [Option<Built>; 2]);

impl Staged {
    pub async fn bases(&self, catalog: &Catalog, before: &Bases) -> Result<Bases> {
        let mut out = Bases::new();
        let new = &self.record.advances[self.record.advances.len() - self.tables.len()..];
        for (a, (t, old, built)) in new.iter().zip(&self.tables) {
            let manifest = match &built[1] {
                Some(b) => Arc::new(b.0.clone()),
                None => match old.clone() {
                    Some(m) => m,
                    None => continue, // External Parquet table has no Lance manifest.
                },
            };
            let files = match (before.get(t), a.from) {
                (Some(b), _) => b.files.clone(),
                (None, Some(v)) => catalog.files(*t, v).await?,
                (None, None) => vec![],
            };
            let gone: BTreeSet<FileId> =
                self.record.retired.iter().filter(|r| r.0 == *t).map(|r| r.1).collect();
            let files = files
                .into_iter()
                .filter(|f| !gone.contains(&f.id) && !gone.contains(&f.fragment))
                .chain(a.files.iter().cloned())
                .collect();
            out.insert(
                *t,
                Base { head: Head { table_id: *t, version: a.to, lance: manifest.version }, manifest, files },
            );
        }
        Ok(out)
    }

    pub async fn land(&mut self, store: &Store) -> Result<()> {
        let built = self
            .tables
            .iter()
            .flat_map(|(t, _, b)| b.iter().enumerate().filter_map(|(i, b)| Some((*t, i, b.clone()?))));
        let write = |(t, i, b): (TableId, usize, Built)| async move {
            let m = write_manifest(store, &Path::from(store.table_path(t)), b).await?;
            Ok::<_, Error>((i == 1).then(|| (t, Arc::new(m))))
        };
        self.written = try_join_all(built.map(write)).await?.into_iter().flatten().collect();
        Ok(())
    }

    pub async fn record(self, store: &Store, catalog: &Catalog) -> Result<()> {
        catalog.commit(&self.record).await?;
        self.written.into_iter().for_each(|(t, m)| store.committed(t, m));
        let mut id_runs = store.id_runs.lock().unwrap();
        for a in &self.record.advances {
            let retired = self.record.retired.iter().any(|r| r.0 == a.table);
            match id_runs.get_mut(&a.table) {
                Some((v, runs)) if !retired && a.from == Some(*v) => {
                    let rs = Arc::make_mut(runs);
                    for f in a.files.iter().filter(|f| f.id == f.fragment && f.tail_end > f.tail_start) {
                        let path = crate::tables::file_path(store, a.table, &format!("f{}", f.id.0));
                        rs.push(crate::keymap::Run { path, tail: f.tail_start..f.tail_end });
                    }
                    *v = a.to;
                }
                _ => drop(id_runs.remove(&a.table)),
            }
        }
        Ok(())
    }
}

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
    let mut round = round.to_vec();
    for t in record.edits.iter().map(|e| e.0).collect::<BTreeSet<_>>() {
        if !round.iter().any(|c| c.table == t) && has_head(t).await? {
            round.push(Change { table: t, files: vec![], deletes: vec![], job: None });
        }
    }
    let data = |c: &Change| c.files.iter().any(|f| f.kind == FileKind::Fragment) || !c.deletes.is_empty();
    let mut fresh = BTreeSet::new();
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
    let steps =
        try_join_all(round.iter().map(|c| {
            step(store, catalog, c, retired(c.table), (tags(c), edits(c.table)), bases.get(&c.table))
        }))
        .await?;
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

pub(crate) type Tags = Option<(u64, Option<JobId>, usize)>;
pub(crate) type Built = (Manifest, Vec<lance_table::format::IndexMetadata>);

pub(crate) async fn put_manifest(
    store: &Store,
    base: &Path,
    tx: Transaction,
    current: Option<&Manifest>,
    tags: Tags,
    edits: &[(TableId, CatalogEdit)],
) -> Result<Manifest> {
    write_manifest(store, base, build_manifest(tx, current, tags, edits)?).await
}

pub(crate) fn build_manifest(
    tx: Transaction,
    current: Option<&Manifest>,
    tags: Tags,
    edits: &[(TableId, CatalogEdit)],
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
        Arc::make_mut(&mut manifest.fragments).iter_mut().zip(ids).for_each(|(f, id)| f.id = id);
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
    static DEFERRED: Arc<std::sync::Mutex<Vec<tokio::task::JoinHandle<Result<()>>>>>;
}

pub async fn deferring<F: Future>(f: F) -> F::Output {
    DEFERRED.scope(Arc::default(), f).await
}

pub(crate) async fn defer(store: &Store, path: &Path, bytes: &bytes::Bytes) -> Result<bool> {
    let Some(puts) = DEFERRED.try_with(Arc::clone).ok().filter(|_| bytes.len() <= 1 << 20) else {
        return Ok(false);
    };
    let oldest = {
        let mut puts = puts.lock().unwrap();
        (puts.len() >= 16).then(|| puts.remove(0))
    };
    if let Some(put) = oldest {
        put.await.map_err(|e| Error::Failed(format!("upload: {e}")))??;
    }
    store.local.landing(path, Some(bytes.clone()));
    let (store, path, bytes) = (store.clone(), path.clone(), bytes.clone());
    let put = async move { (store.put(&path, bytes).await, store.local.landing(&path, None)).0 };
    puts.lock().unwrap().push(tokio::spawn(put));
    Ok(true)
}

pub async fn landed() -> Result<()> {
    let puts = DEFERRED.try_with(|p| std::mem::take(&mut *p.lock().unwrap())).unwrap_or_default();
    try_join_all(puts).await.map_err(|e| Error::Failed(format!("upload: {e}")))?.into_iter().collect()
}

pub const OUTAGE: Backoff = Backoff {
    first: Duration::from_millis(100),
    cap: Duration::from_secs(5),
    deadline: Duration::from_secs(15),
};
const ATTEMPT: Duration = Duration::from_secs(5);

pub(crate) async fn retry<T, F: Future<Output = Result<T>>>(
    b: &Backoff,
    mut f: impl FnMut() -> F,
) -> Result<T> {
    let (start, mut n) = (tokio::time::Instant::now(), 0);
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
    pub(crate) async fn outage<T, F: Future<Output = Result<T>>>(&self, f: impl FnMut() -> F) -> Result<T> {
        use std::sync::atomic::Ordering::Relaxed;
        let (b, within) = match self.lost.load(Relaxed) {
            true => (Backoff { deadline: Duration::ZERO, ..OUTAGE }, ATTEMPT),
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
        retry_timeout: Duration::from_secs(1),
        ..Default::default()
    };
    let options = std::iter::once(("connect_timeout".to_owned(), "2s".to_owned())).chain(options);
    let s3 = options.fold(AmazonS3Builder::new().with_url(url.to_string()), set).with_retry(config);
    Ok(Box::new(s3.build().map_err(crate::objstore::store_error)?))
}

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
        Error::Transient(e) => Error::Failed(e),
        e => e,
    };
    store.outage(put).await.map_err(gave_up)
}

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
