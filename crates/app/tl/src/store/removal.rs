//! `tl store rm`: what it would delete, and deleting exactly that. The folder of the project and everything in
//! Git stay, and so do secrets, with the identity that their encryption depends on.
use std::path::Path;

use tl_api::{Consumer, RemovalPreview};
use tl_cli::{LocalProject, neighbours};
use tl_core::{Error, Result, runtime};
use tl_engine::ProjectStore;
use tl_repo::GitRepository;

use super::{host, local};
use crate::serve::owner;
use crate::source::blocking;

/// Active runs that a preview names.
const NAMED: usize = 16;

/// Projects beside this one whose source depends on it.
fn consumers(root: &Path) -> Result<Vec<Consumer>> {
    let mut found = Vec::new();
    let (Some(parent), Ok(own)) = (root.parent(), GitRepository::open(root)) else { return Ok(found) };
    let (own_root, addresses) = (root.canonicalize().map_err(runtime)?, own.remote_urls()?);
    for (project, folder) in neighbours(parent)? {
        let Ok(repo) = GitRepository::open(&folder) else { continue };
        if folder.canonicalize().map_err(runtime)? == own_root {
            continue;
        }
        let mut add = |alias: &str, kind: &str| {
            found.push(Consumer { project: project.clone(), alias: alias.into(), kind: kind.into() });
        };
        // A neighbour whose files are broken must not hide that it depends on this project.
        for (alias, pin) in repo.checkout_lock()?.deps {
            let place = repo.fetch_location(&pin.git)?;
            let place = place.strip_prefix("file://").unwrap_or(&place);
            let here = Path::new(place).canonicalize().is_ok_and(|place| own_root.starts_with(&place));
            let prefix = pin.path.as_deref().unwrap_or_default().trim_matches('/');
            let named = here || addresses.contains(&pin.git);
            if named && prefix == own.prefix().trim_matches('/') {
                add(&alias, "pin");
            }
        }
        for (alias, checkout) in repo.local_overrides()? {
            if folder.join(checkout).canonicalize().is_ok_and(|checkout| checkout == own_root) {
                add(&alias, "dev");
            }
        }
    }
    Ok(found)
}

async fn look(project: &LocalProject) -> Result<Option<(ProjectStore, RemovalPreview)>> {
    let place = local(&project.store, &project.name)?;
    let Some(store) = ProjectStore::open_to_remove(place, &host()?).await? else { return Ok(None) };
    let Some(census) = store.census().await? else { return Ok(None) };
    let root = project.root.clone();
    let preview = RemovalPreview {
        project: project.name.clone(),
        store: project.store.display().to_string(),
        store_id: store.id.0.clone(),
        bytes: census.bytes,
        files: census.files,
        runs: census.runs,
        branches: census.branches,
        commits: census.commits,
        live: owner::live(&store.id)?,
        active_count: census.active.len() as u64,
        active_runs: census.active.into_iter().take(NAMED).collect(),
        consumers: blocking(move || consumers(&root)).await?,
        bucket: store.place.bucket(),
        token: census.print,
    };
    Ok(Some((store, preview)))
}

pub async fn preview(project: &LocalProject) -> Result<Option<RemovalPreview>> {
    Ok(look(project).await?.map(|(_, preview)| preview))
}

pub async fn remove(project: &LocalProject, confirmed: &RemovalPreview) -> Result<()> {
    let seen = |found: Option<(ProjectStore, RemovalPreview)>| {
        let same = |now: &RemovalPreview| now.store_id == confirmed.store_id && now.token == confirmed.token;
        found.filter(|(_, now)| same(now)).ok_or(Error::PlanStale)
    };
    let (store, now) = seen(look(project).await?)?;
    now.check_idle()?;
    // Nobody else may own the store from here on. What the owner still did shows in the second look.
    let _seat = owner::evict(&store.id).await?;
    let (store, now) = seen(look(project).await?)?;
    now.check_idle()?;
    store.remove(&confirmed.token).await
}
