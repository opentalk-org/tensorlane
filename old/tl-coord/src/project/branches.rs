//! A caller supplies names. Only the owner can issue fenced ref changes.
use super::Project;
use tl_api::{BranchChange, BranchHead, RunTag, TagChange, TagPage};
use tl_core::{Error, Result, invalid};
use tl_pack::ArtifactReader;
use tl_run::{Caller, CommitId};
use tl_store::{RefCursor, RefEdit, References, Retirement, Store, StreamingStore};
mod changes;
mod collection;
mod forward;
mod heads;
pub(super) mod superseded;
pub use heads::WALK as BRANCH_WALK;

/// Owner policy is independent of files sent by the client: these names
/// can move forward but are never deleted or reset.
fn fixed(branch: &str) -> bool {
    branch == "main" || branch.starts_with('v')
}

fn stored<'a>(
    names: &'a tl_graph::SourceMap,
    path: &str,
    action: &str,
) -> Result<(&'a tl_graph::PortRef, Option<&'a tl_graph::InputRef>)> {
    let (name, column) =
        path.rsplit_once('.').filter(|(t, _)| t.contains(':')).map_or((path, None), |(t, c)| (t, Some(c)));
    let table = names
        .tables
        .get(name)
        .filter(|t| !t.ephemeral && !names.unresolved.contains(name) && !names.unresolved.contains(path))
        .ok_or_else(|| invalid(format!("unknown {action} table")))?;
    let field = match column {
        Some(c) if !table.temp.contains(c) => {
            Some(table.columns.get(c).ok_or_else(|| invalid("unknown stored column"))?)
        }
        None if table.temp.is_empty() => None,
        _ => return Err(invalid("temporary columns cannot be retained or dropped")),
    };
    Ok((table, field))
}

pub(super) fn now_s() -> Result<u64> {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    now.map(|elapsed| elapsed.as_secs()).map_err(tl_core::runtime)
}

pub struct BranchPages<S> {
    store: Store<S>,
    scope: std::sync::Arc<tl_run::Scope>,
    cursor: RefCursor,
}

impl<S> Project<S>
where
    Store<S>: ArtifactReader + References + Clone + Send + 'static,
{
    pub fn refs(&self, caller: &Caller) -> Result<BranchPages<S>> {
        self.known(caller)?;
        let scope = caller.scope.clone();
        Ok(BranchPages { store: self.store.clone(), scope, cursor: RefCursor::default() })
    }

    pub fn tags(&self, caller: &Caller, after: Option<(String, String)>) -> Result<TagPage> {
        self.authorize(caller)?;
        let cursor = after.as_ref().map(|(name, version)| (name.as_str(), version.as_str()));
        let (version, pins) = self.store.tags(cursor)?;
        let mut entries = Vec::with_capacity(pins.len());
        for pin in pins {
            let name = pin.id.strip_prefix("tag/").ok_or(Error::PlanStale)?.to_owned();
            entries.push(RunTag { name, run_id: pin.path, commit: pin.commit, created_at: pin.created_at });
        }
        Ok(TagPage { version, entries })
    }

    /// The commit a read of `name` means when that is a tag and no branch. A
    /// token limited to branches reads no commit, so it reads no tag either.
    pub fn tagged(&self, caller: &Caller, name: &str) -> Result<Option<tl_run::CommitId>> {
        self.known(caller)?;
        if caller.scope.branches.is_some() { Ok(None) } else { self.store.tagged(name) }
    }

    pub fn change_tag(&self, caller: &Caller, name: &str, commit: &str, change: TagChange) -> Result<()> {
        self.authorize(caller)?;
        if !tl_lang::valid_reference(name) || name.len() > 128 {
            return Err(invalid("expected a valid tag name of at most 128 bytes"));
        }
        match change {
            TagChange::Create { run } => self.store.tag_run(name, &run, commit),
            TagChange::Remove { version } => self.store.remove_tag(name, commit, &version),
        }
    }

    pub async fn change_branch(
        &self,
        caller: &Caller,
        branch: &str,
        change: BranchChange,
    ) -> Result<Option<CommitId>> {
        self.admit(caller, branch)?;
        if let BranchChange::Reset(to) | BranchChange::FastForward(to) = &change {
            caller.scope.branch(to)?;
        }
        if !tl_lang::valid_reference(branch) || branch.starts_with("failed/") {
            return Err(invalid("expected a valid data branch"));
        }
        // `None` deletes; `Some` resets to an earlier data branch or commit.
        let reset = match change {
            BranchChange::FastForward(to) => return self.fast_forward(branch, to).await.map(Some),
            BranchChange::Delete => None,
            BranchChange::Reset(to) => Some(to),
        };
        if fixed(branch) {
            return Err(Error::PermissionDenied("protected data branch".into()));
        }
        let head = self.store.head(branch)?;
        if head.expected.is_none() {
            return Err(Error::NotFound("branch does not exist".into()));
        }
        let edit = match reset {
            None => RefEdit::Delete { head },
            Some(to) => {
                if !tl_lang::valid_reference(&to) || to.starts_with("failed/") {
                    return Err(invalid("expected an earlier data branch or commit"));
                }
                RefEdit::Reset { head, to }
            }
        };
        self.store.edit_ref(edit).await
    }
    pub fn with_cleanup(mut self, cleanup: Option<tl_store::Cleanup>) -> Self {
        self.cleanup = cleanup.map(std::sync::Arc::new);
        self
    }

    pub async fn maintenance(
        &self,
        caller: &Caller,
        request: tl_api::Maintenance,
    ) -> Result<tokio::sync::mpsc::Receiver<Result<tl_api::Change>>>
    where
        Store<S>: Retirement + StreamingStore,
    {
        self.maintain(caller, request, None).await
    }

    pub(super) async fn maintain(
        &self,
        caller: &Caller,
        request: tl_api::Maintenance,
        // The time of a scheduled cleanup; a person's request has none.
        scheduled: Option<u64>,
    ) -> Result<tokio::sync::mpsc::Receiver<Result<tl_api::Change>>>
    where
        Store<S>: Retirement + StreamingStore,
    {
        use tl_api::{Change, Maintenance};
        // A comparison leaves out what the caller may not see.
        let compares = matches!(request, Maintenance::Diff { .. });
        if compares && caller.scope.branches.is_none() {
            self.known(caller)?;
        } else {
            self.authorize(caller)?;
        }
        let scope = caller.scope.clone();
        let principal = caller.principal.clone();
        let active = self.reserve().await?;
        let store = self.store.clone();
        let streaming = self.streaming.clone();
        let online = self.online.clone();
        let repository = self.archives();
        let codes = self.accounting.codes.clone();
        let (output, rx) = tokio::sync::mpsc::channel(16);
        let tx = output.clone();
        let cleanup = self.cleanup.clone();
        let admissions = self.admissions.clone();
        let task = tokio::task::spawn_blocking(move || {
            let _active = active;
            let send = |change| tx.blocking_send(Ok(change)).map_err(|_| Error::PlanStale);
            let emit = |pin: tl_store::PinEntry| {
                send(Change::Pin {
                    kind: pin.kind().into(),
                    id: pin.id,
                    commit: pin.commit,
                    path: pin.path,
                    canonical_path: pin.canonical_path,
                    column: pin.column,
                    port: pin.port,
                    lineage: pin.lineage.map(|l| l.0),
                    snapshot: pin.snapshot_hash,
                })
            };
            match request {
                Maintenance::Policy(value) => {
                    let parsed = value.as_deref().map(collection::parse_policy).transpose()?;
                    if cleanup.is_none() && parsed.as_ref().is_some_and(|policy| policy.auto) {
                        return Err(invalid(
                            "this store cannot delete objects, so it cannot clean up by itself",
                        ));
                    }
                    send(Change::Policy(store.collector().gc_policy(parsed)?))
                }
                Maintenance::Gc(gc) => {
                    let proposed = gc.policy.as_deref().map(collection::parse_policy).transpose()?;
                    let request = collection::Request {
                        branch: gc.branch,
                        dry_run: gc.dry_run,
                        target: gc.drop,
                        stamp: gc.stamp,
                        brief: gc.brief,
                        proposed,
                        scheduled: scheduled.is_some(),
                        now: scheduled.map_or_else(now_s, Ok)?,
                        admissions,
                    };
                    collection::collect(
                        &store,
                        &streaming,
                        &online,
                        &repository,
                        &codes,
                        cleanup.as_deref(),
                        &principal,
                        request,
                        &send,
                    )
                }
                Maintenance::Unpin(target) => emit(store.unpin(&target)?),
                Maintenance::Pins => {
                    let mut cursor: Option<(String, String)> = None;
                    loop {
                        let (version, page) =
                            store.pin_page(false, cursor.as_ref().map(|(k, v)| (k.as_str(), v.as_str())))?;
                        let Some(last) = page.last() else { return Ok(()) };
                        cursor =
                            Some((last.id.strip_prefix("pin/").ok_or(Error::PlanStale)?.into(), version));
                        page.into_iter().try_for_each(&emit)?;
                    }
                }
                Maintenance::Pin { target, reference } => {
                    let name = reference.as_deref().unwrap_or(&target);
                    if !tl_lang::valid_reference(name) || name.starts_with("failed/") {
                        return Err(invalid("invalid pin reference"));
                    }
                    let snapshot = store.history().read_version(name)?;
                    let authorized = super::inputs::authorize(snapshot.base())?;
                    let mut scope = vec![];
                    if reference.is_some() {
                        let catalog = super::inputs::source_map(&repository, authorized)?;
                        let (table, column) = stored(&catalog, &target, "pin")?;
                        // Record the selected field's producer first. An extension
                        // can inherit its row identity from a different port.
                        if let Some(field) = column {
                            scope.extend([field.clone(), table.row.clone()]);
                        } else {
                            scope.push(table.row.clone());
                            scope.extend(table.columns.values().cloned());
                        }
                    } else if snapshot.base().manifest.id != target {
                        return Err(invalid("expected a full commit ID"));
                    }
                    emit(store.pin(&snapshot, target, &scope)?)
                }
                Maintenance::Diff { range } => {
                    let (a, b) = range
                        .split_once("..")
                        .filter(|(a, b)| {
                            [a, b].iter().all(|n| tl_lang::valid_reference(n) && !n.starts_with("failed/"))
                        })
                        .ok_or_else(|| invalid("expected two references a..b"))?;
                    let nodes = visible(&store, &repository, &scope, [a, b])?;
                    let sees = |node: &str| nodes.as_ref().is_none_or(|nodes| nodes.contains(node));
                    store.compare(
                        [a, b],
                        |headers| {
                            if nodes.is_none() {
                                repository.diff(&headers, |line| send(Change::Source(line)))?;
                            }
                            let [old, new] = headers.each_ref().map(|h| &h.metrics);
                            for key in old.keys().chain(new.keys().filter(|k| !old.contains_key(k))) {
                                let pair = [old, new]
                                    .map(|m| m.get(key).map(|s| (s.rows, s.bytes, s.worker_s, s.usd)));
                                if pair[0] != pair[1] && sees(&key.0) {
                                    send(Change::Metrics {
                                        lineage: key.0.clone(),
                                        rows: pair.map(|m| m.map(|s| s.0)),
                                        bytes: pair.map(|m| m.map(|s| s.1)),
                                        worker_s: pair.map(|m| m.map(|s| s.2)),
                                        usd: pair.map(|m| m.map(|s| s.3)),
                                    })?;
                                }
                            }
                            Ok(())
                        },
                        |node, port, block, [before, after]| {
                            if !sees(node) {
                                return Ok(());
                            }
                            let Some(port) = port else {
                                return send(Change::Operation { lineage: node.to_owned(), before, after });
                            };
                            send(Change::Output {
                                lineage: node.to_owned(),
                                port: port.to_owned(),
                                block,
                                before,
                                after,
                            })
                        },
                    )
                }
            }
        });
        tokio::spawn(async move {
            if let Err(error) = task.await.map_err(tl_core::runtime).and_then(|result| result) {
                let _ = output.send(Err(error)).await;
            }
        });
        Ok(rx)
    }
}

impl<S> BranchPages<S>
where
    Store<S>: References,
{
    /// An empty page can consist entirely of tombstones. Only None ends a listing.
    pub fn page(&mut self) -> Result<Option<Vec<BranchHead>>> {
        Ok(self.store.refs(&mut self.cursor)?.map(|page| {
            page.into_iter()
                .filter(|(name, _)| self.scope.enters(name))
                .map(|(name, entry)| BranchHead { name, commit: entry.commit, updated_at: entry.updated_at })
                .collect()
        }))
    }
}

/// The operations that make the tables a caller may see, in either version.
/// None shows every operation.
fn visible<S>(
    store: &Store<S>,
    repository: &super::inputs::Archives,
    scope: &tl_run::Scope,
    versions: [&str; 2],
) -> Result<Option<tl_core::Set<String>>>
where
    Store<S>: ArtifactReader + Clone,
{
    let Some(tables) = &scope.tables else { return Ok(None) };
    let mut nodes = tl_core::Set::new();
    for version in versions {
        let snapshot = store.history().read_version(version)?;
        let names = super::inputs::source_map(repository, super::inputs::authorize(snapshot.base())?)?;
        for table in tables.iter().filter_map(|name| names.tables.get(name)) {
            nodes.insert(table.row.node.0.clone());
            nodes.extend(table.columns.values().map(|column| column.node.0.clone()));
        }
    }
    Ok(Some(nodes))
}
