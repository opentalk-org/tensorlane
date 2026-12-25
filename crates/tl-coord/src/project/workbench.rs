use super::{Project, inputs};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use tl_api::{EditorRequest, Revision};
use tl_core::{Error, Result, invalid, runtime};
use tl_pack::ArtifactReader;
use tl_repo::Repository;
use tl_run::{Caller, GitRevision};
use tl_store::Store;

/// The results that a table keeps. A `temp` helper column has none.
fn kept(table: &tl_graph::PortRef) -> impl Iterator<Item = &tl_graph::InputRef> {
    let columns = table.columns.iter().filter(|(name, _)| !table.temp.contains(*name));
    std::iter::once(&table.row).chain(columns.map(|(_, column)| column))
}

/// Compiled archived commits for Workbench editor requests, most recent last.
/// Compiling a commit's source is the expensive part, so a few stay warm.
pub(super) type Editors = Arc<Mutex<Vec<(String, Arc<Mutex<Archived>>)>>>;
const WARM: usize = 4;

pub(super) struct Archived {
    editor: tl_lsp::Editor,
    source: tl_repo::GitVfs,
    /// The .tlane files that define tables: the files a plan can target.
    planned: Vec<String>,
}

fn unresolved() -> Error {
    invalid("expected a commit or frozen source")
}

impl<S> Project<S>
where
    Store<S>: ArtifactReader + Clone + Send + 'static,
{
    /// Open (or reuse a warm) compilation of a commit or a proposal.
    fn opener(&self, branch: String) -> impl Fn(&Revision) -> Result<Arc<Mutex<Archived>>> + Send + 'static {
        let (store, root, editors) = (self.store.clone(), self.archives(), self.editors.clone());
        let (checkout, syntax) = (self.repository.clone(), self.syntax.clone());
        move |revision| {
            let id = match revision {
                Revision::Commit(commit) => commit.clone(),
                Revision::Proposed(source, overrides) => {
                    serde_json::to_string(&(source, overrides)).map_err(runtime)?
                }
                _ => return Err(unresolved()),
            };
            if let Some((_, warm)) = editors.lock().unwrap().iter().find(|(c, _)| *c == id) {
                return Ok(warm.clone());
            }
            let compiled = match revision {
                Revision::Commit(commit) => {
                    let snapshot = store.history().read_at(&branch, Some(commit), false)?;
                    let base = snapshot.base();
                    base.destination.as_ref().ok_or_else(|| invalid("expected a published commit"))?;
                    let mut old = inputs::historical(&root, inputs::authorize(base)?)?;
                    tl_plan::resolve_graph(&base.snapshot(), &mut old.current)?;
                    old
                }
                Revision::Proposed(preview, overrides) => {
                    let repo = tl_repo::GitRepository::open(&checkout)?;
                    let source = repo.at_preview(preview)?;
                    let cfg = tl_lang::project_manifest(&source, None)?;
                    super::preview::compile(&repo, source, &cfg, false, Some(syntax.clone()), overrides)?
                }
                _ => return Err(unresolved()),
            };
            let mut planned: Vec<String> = compiled
                .current
                .names
                .tables
                .keys()
                .filter_map(|name| name.split_once(':').map(|(file, _)| file.to_owned()))
                .filter(|file| file.ends_with(".tlane") && !file.starts_with('@'))
                .collect();
            planned.dedup();
            let archived = Arc::new(Mutex::new(Archived {
                editor: tl_lsp::Editor::archived(compiled.current),
                source: compiled.source,
                planned,
            }));
            let mut list = editors.lock().unwrap();
            list.retain(|(c, _)| *c != id);
            list.push((id, archived.clone()));
            if list.len() > WARM {
                list.remove(0);
            }
            Ok(archived)
        }
    }

    /// The files of a commit or a proposal, not compiled.
    fn files(&self, branch: String) -> impl Fn(&Revision) -> Result<Arc<Mutex<Archived>>> + Send + 'static {
        let (store, checkout) = (self.store.clone(), self.repository.clone());
        move |revision| {
            let repo = tl_repo::GitRepository::open(&checkout)?;
            let source = match revision {
                Revision::Commit(commit) => {
                    let snapshot = store.history().read_at(&branch, Some(commit), false)?;
                    let git = &inputs::authorize(snapshot.base())?.0.manifest.git;
                    repo.at_commit(&GitRevision::parse(&git.git_sha)?, &Default::default())?
                }
                Revision::Proposed(preview, _) => repo.at_preview(preview)?,
                _ => return Err(unresolved()),
            };
            Ok(Arc::new(Mutex::new(Archived { editor: Default::default(), source, planned: Vec::new() })))
        }
    }

    /// The .tlane files of a proposal that define tables. Compiling it here
    /// also warms the editor the Workbench queries next.
    pub(crate) async fn planned_files(
        &self,
        branch: String,
        proposed: crate::project::run::Proposed,
    ) -> Result<Vec<String>> {
        let (open, active) = (self.opener(branch), self.reserve().await?);
        tokio::task::spawn_blocking(move || {
            let _active = active;
            Ok(open(&Revision::Proposed(proposed.0, proposed.1))?.lock().unwrap().planned.clone())
        })
        .await
        .map_err(runtime)?
    }

    /// Answer editor requests with the same [`tl_lsp::Editor`] that `tl lsp`
    /// runs. A commit uses its archived source and the owner's restored
    /// compilation; a proposal (Plan mode) uses the source `tl plan` froze.
    /// Local and hosted owners take this one path.
    pub async fn editor(
        &self,
        caller: &Caller,
        branch: String,
        revision: Revision,
        requests: Vec<EditorRequest>,
    ) -> Result<Vec<Value>> {
        self.authorize(caller)?;
        tl_core::repo_path(&branch)?;
        if requests.len() > 512 {
            return Err(invalid("at most 512 editor requests per batch"));
        }
        let plain = requests.iter().all(|r| tl_lsp::plain(&r.method, &r.path));
        let (files, compiled) = (self.files(branch.clone()), self.opener(branch));
        let active = self.reserve().await?;
        tokio::task::spawn_blocking(move || {
            let _active = active;
            let archived = match (!plain).then(|| compiled(&revision)) {
                // Source that does not compile still has files and diagnostics,
                // which the editor makes itself, as in `tl lsp`.
                None | Some(Err(Error::Definition(_) | Error::Schema(_))) => files(&revision)?,
                Some(opened) => opened?,
            };
            let mut guard = archived.lock().unwrap();
            let Archived { editor, source, .. } = &mut *guard;
            let mut frontend = tl_lang::Frontend::new(tl_sql::validate_view);
            requests
                .into_iter()
                .map(|r| {
                    // Project-wide methods (`tensorlane/files`) name no document.
                    let path = if r.path.is_empty() { "" } else { tl_core::repo_path(&r.path)? };
                    if r.method == "initialize" {
                        return Ok(json!({"result":{"capabilities":tl_lsp::capabilities()}}));
                    }
                    let params = serde_json::to_value(r.params).map_err(runtime)?;
                    // Errors stay per request so one bad position does not fail the batch.
                    Ok(match editor.request(&mut frontend, source, path, &r.method, &params) {
                        Ok(result) => json!({"result":result}),
                        Err(error) => json!({"error":error.to_string()}),
                    })
                })
                .collect()
        })
        .await
        .map_err(runtime)?
    }

    /// Reuse the SQL binder's archived names and catalog proofs. A page is
    /// bounded by source bindings, independent of how many rows they hold.
    pub async fn snapshot_tables(
        &self,
        caller: &Caller,
        branch: String,
        commit: String,
        after: Option<String>,
    ) -> Result<tl_api::SnapshotTables> {
        self.known(caller)?;
        let scope = caller.scope.clone();
        if scope.branches.is_some() {
            return Err(Error::PermissionDenied("this token does not allow that commit".into()));
        }
        tl_core::repo_path(&branch)?;
        if branch.starts_with("failed/") {
            return Err(invalid("expected a successful data branch"));
        }
        let (store, root, active) = (self.store.clone(), self.archives(), self.reserve().await?);
        tokio::task::spawn_blocking(move || {
            let _active = active;
            let snapshot = store.history().read_at(&branch, Some(&commit), false)?;
            let base = snapshot.base();
            let git = &base.manifest.git;
            let mut page =
                tl_api::SnapshotTables { run_id: git.run_id.clone(), names: Vec::new(), next: None };
            if base.destination.is_some() {
                let mut old = inputs::historical(&root, inputs::authorize(base)?)?;
                let c = &mut old.current;
                tl_plan::resolve_graph(&base.snapshot(), c)?;
                let catalog = &c.names;
                let mut candidates = catalog.tables.iter().filter(|(name, table)| {
                    after.as_ref().is_none_or(|cursor| *name > cursor)
                        && !catalog.unresolved.contains(*name)
                        && !table.ephemeral
                        && scope.sees(name)
                });
                let selected_page: Vec<_> = candidates.by_ref().take(256).collect();
                page.next = if candidates.next().is_some() {
                    selected_page.last().map(|(name, _)| (*name).clone())
                } else {
                    None
                };
                let selected =
                    selected_page.iter().flat_map(|(_, t)| kept(t).map(|r| r.node.clone())).collect();
                // An outdated table is left out like one that never ran.
                let stored = store.history().current_tables(&snapshot, &selected)?;
                page.names = selected_page
                    .into_iter()
                    .filter(|(_, t)| {
                        kept(t).all(|r| {
                            stored.contains_key(&(r.node.clone(), r.port.clone().unwrap_or_default()))
                        })
                    })
                    .map(|(name, _)| name.clone())
                    .collect();
            }
            Ok(page)
        })
        .await
        .map_err(runtime)?
    }
}
