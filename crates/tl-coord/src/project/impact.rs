//! Impact of an upstream checkout on this project: what `tl plan` would
//! recompute if `[deps.override]` pointed each named alias at that checkout.
//! The override exists only in memory (`GitRepository::overriding`); the
//! checkouts, `tl.local.toml` and the store's archived overrides stay as they
//! are. Planning is the ordinary preview path, so nothing is admitted.
use super::{
    Project,
    preview::{Prepared, Proposal},
    summary,
};
use serde_json::{Value, json};
use std::path::PathBuf;
use tl_api::{Plan, Selection, Target};
use tl_core::{Map, Result, invalid, runtime};
use tl_pack::ArtifactReader;
use tl_run::Caller;
use tl_store::{Catalog, Store};

/// Plans per request, as for a Workbench Plan preview.
const FILES: usize = 32;

impl<S: Send + Sync + 'static> Project<S>
where
    Store<S>: Catalog + ArtifactReader + Clone + Send + 'static,
{
    /// One plan summary, or the planning error, per .tlane file that defines
    /// tables. `checkouts` maps a dependency alias to an upstream checkout
    /// root chosen by the owner process, never by a remote caller.
    pub async fn impact(
        &self,
        caller: &Caller,
        branch: String,
        checkouts: Map<String, PathBuf>,
    ) -> Result<Value> {
        self.authorize(caller)?;
        if !tl_lang::valid_reference(&branch) {
            return Err(invalid("expected a valid data branch"));
        }
        if checkouts.is_empty() || checkouts.values().any(|p| !p.is_absolute()) {
            return Err(invalid("impact requires absolute upstream checkouts"));
        }
        let (root, dir, chosen) = (self.repository.clone(), self.store_directory.clone(), checkouts.clone());
        let (source, overrides) = tokio::task::spawn_blocking(move || {
            let repo = tl_repo::GitRepository::open(&root)?;
            if repo.bare() {
                return Err(invalid("impact plans a local checkout"));
            }
            let repo = repo.overriding(&chosen)?;
            repo.proposal(&dir, false, |v| Ok(tl_lang::project_manifest(v, None)?.deps.into_keys().collect()))
        })
        .await
        .map_err(runtime)??;
        // The files to plan come from the project's own source with its
        // configured overrides; the editor cannot mount in-memory ones.
        let configured = overrides.iter().filter(|(alias, _)| !checkouts.contains_key(*alias));
        let configured = configured.map(|(a, p)| (a.clone(), p.clone())).collect();
        let files = self.planned_files(branch.clone(), (source.clone(), configured)).await?;
        if files.len() > FILES {
            return Err(invalid(format!("Impact plans at most {FILES} .tlane files")));
        }
        let mut plans = Vec::new();
        for file in files {
            let plan = Plan {
                source: source.clone(),
                overrides: overrides.clone(),
                selection: Selection {
                    target: Target::File { path: file.clone(), names: Vec::new() },
                    from_ref: None,
                    cache: None,
                },
                branch: Some(branch.clone()),
                local_branch: None,
                user_branch: None,
                locked: false,
            };
            plans.push(match self.prepare(caller, Proposal::Impact(plan, checkouts.clone())).await {
                Ok(Prepared { plan, names, selection, head, seed, .. }) => {
                    json!({"file":file,"summary":summary::render(plan, &names, &selection.paths, head, &seed)})
                }
                Err(error) => json!({"file":file,"error":error.to_string()}),
            });
        }
        Ok(json!({"plans":plans}))
    }
}
