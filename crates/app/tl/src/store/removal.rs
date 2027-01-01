//! `tl store rm`: what it would delete, and deleting exactly that. The folder of the project and everything in
//! Git stay, and so do secrets, with the identity that their encryption depends on.
use std::path::Path;

use tl_api::{Consumer, Removal, RemovalPreview};
use tl_cli::{LocalProject, neighbours};
use tl_core::{Digest, Error, Hash, Result, invalid, runtime};
use tl_engine::ProjectStore;
use tl_repo::GitRepository;

use super::{host, place};
use crate::serve::apps::Apps;
use crate::serve::owner::{self, Seat};
use crate::source::{blocking, on_disk};

/// Active runs that a preview names.
const NAMED: usize = 16;
/// The document with the tokens of a store. An app withdraws its own as it ends.
const TOKENS: &str = "tokens";
/// Objects of a store that are listed at once.
const PAGE: usize = 1000;
/// How often tokens may change between the last look and the deletion. Each app withdraws one.
const TRIES: usize = 64;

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
            let place = on_disk(&folder, &repo.fetch_location(&pin.git)?);
            let here = place.is_some_and(|place| own_root.starts_with(&place));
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
    if let Some(name) = &project.bucket {
        return Err(invalid(format!(
            "tl store rm deletes no store of a bucket profile, which others may use: delete the data of bucket:{name} \
             where the bucket is"
        )));
    }
    let place = place(project)?;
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

/// Changes with everything in a store but its tokens.
async fn content(store: &ProjectStore) -> Result<Hash> {
    let tokens = ProjectStore::document_key(TOKENS);
    let (mut print, mut after) = (Digest::new("store-content-v1"), None::<String>);
    loop {
        let page = store.objects().list("", after.as_deref(), PAGE).await?;
        for entry in page.iter().filter(|entry| entry.key != tokens) {
            print.add(entry.key.as_bytes());
            print.add(&entry.len.to_be_bytes());
            print.add(&entry.modified_ms.to_be_bytes());
        }
        if page.len() < PAGE {
            return Ok(print.finish());
        }
        after = page.last().map(|entry| entry.key.clone());
    }
}

/// The answer of a Workbench that calls the project `name`: what a removal would delete, or nothing once it is done.
/// `apps` are those of the window, which use the store beside its owner. A window that owns the store itself has it
/// `held`.
pub async fn answer(
    project: &LocalProject,
    name: &str,
    asked: &Removal,
    held: Option<&Seat>,
    apps: &Apps,
) -> Result<Option<RemovalPreview>> {
    let confirmed = asked.confirmed()?;
    if confirmed.is_some_and(|(confirmed, _)| confirmed != name) {
        return Err(invalid(format!("the name to confirm is {name}")));
    }
    let named = |found| RemovalPreview { project: name.to_owned(), ..found };
    let Some((_, token)) = confirmed else { return Ok(preview(project).await?.map(named)) };
    // Nothing starts from here on, whatever the end of this is.
    let removing = apps.remove(name).await?;
    let missing = || Error::NotFound(format!("{name} has no data"));
    let (store, _) = look(project).await?.ok_or_else(missing)?;
    // Taken before the look that has to be the confirmed one, so it is what somebody confirmed.
    let content_then = content(&store).await?;
    let mut found = look(project).await?.map(|(_, found)| named(found)).ok_or_else(missing)?;
    if found.token != token {
        return Err(Error::PlanStale);
    }
    found.check_consumers(asked.force)?;
    found.check_idle()?;
    if !removing.stop().await {
        delete(project, &found, held).await?;
        return Ok(None);
    }
    // An app withdraws its token as it ends, maybe a moment later, which is no reason to ask again. Anything else is.
    for _ in 0..TRIES {
        let (store, left) = look(project).await?.ok_or(Error::PlanStale)?;
        // This listing comes after the one of the new token, so nothing gets into that unseen.
        if left.store_id != found.store_id || content(&store).await? != content_then {
            return Err(Error::PlanStale);
        }
        found.token = left.token;
        match delete(project, &found, held).await {
            Err(Error::PlanStale) => {}
            done => return done.map(|()| None),
        }
    }
    Err(Error::PlanStale)
}

pub async fn remove(project: &LocalProject, confirmed: &RemovalPreview) -> Result<()> {
    delete(project, confirmed, None).await
}

async fn delete(project: &LocalProject, confirmed: &RemovalPreview, held: Option<&Seat>) -> Result<()> {
    let seen = |found: Option<(ProjectStore, RemovalPreview)>| {
        let same = |now: &RemovalPreview| now.store_id == confirmed.store_id && now.token == confirmed.token;
        found.filter(|(_, now)| same(now)).ok_or(Error::PlanStale)
    };
    let (store, now) = seen(look(project).await?)?;
    now.check_idle()?;
    // Nobody else may own the store from here on. What the owner still did shows in the second look.
    let _seat = if held.is_some() { None } else { Some(owner::evict(&store.id).await?) };
    let (store, now) = seen(look(project).await?)?;
    now.check_idle()?;
    store.remove(&confirmed.token).await
}

#[cfg(test)]
mod tests {
    use std::fs::{create_dir_all, write};

    use tl_engine::{Place, StoreHost};

    use super::*;

    #[tokio::test]
    async fn only_tokens_may_change_between_the_last_look_and_the_deletion() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");
        for part in ["locks", "slab"] {
            create_dir_all(cache.join(part)).unwrap();
        }
        let root = dir.path().join("store");
        let host = StoreHost { cache, postgres: None };
        let store = ProjectStore::open(Place::Disk(root.clone()), &host).await.unwrap();
        let tokens = ProjectStore::document_key(TOKENS);
        let put = |key: &str, data: &str| {
            create_dir_all(root.join(key).parent().unwrap()).unwrap();
            write(root.join(key), data).unwrap();
        };
        let head = ProjectStore::document_key("x").replace("control/x", "heads/main");
        let heads = head.trim_end_matches("/main");
        put(&tokens, "one");
        let before = content(&store).await.unwrap();
        put(&tokens, "another one");
        assert_eq!(content(&store).await.unwrap(), before);
        // Nothing else passes for them, whatever its name ends with.
        let mut before = before;
        for key in ["shared", "blobs", "commits", heads].map(|place| format!("{place}/control/tokens")) {
            put(&key, "not the tokens");
            let now = content(&store).await.unwrap();
            assert_ne!(now, before, "{key}");
            before = now;
        }
        // The counts of a preview would not show another head.
        put(&head, "c1");
        let ran = content(&store).await.unwrap();
        assert_ne!(ran, before);
        put(&head, "c22");
        assert_ne!(content(&store).await.unwrap(), ran);
    }

    #[test]
    fn a_relative_address_counts_from_the_folder_that_names_it() {
        let dir = tempfile::tempdir().unwrap();
        let folder = |name: &str| {
            let folder = dir.path().join(name);
            create_dir_all(&folder).unwrap();
            write(folder.join("tl.toml"), "").unwrap();
            let done = tl_repo::tool_command("git").arg("-C").arg(&folder).args(["init", "-q"]).status();
            assert!(done.unwrap().success());
            folder
        };
        let (lib, work) = (folder("lib"), folder("work"));
        folder("other");
        let lock = format!("[deps.shared]\ngit = \"../lib\"\nrev = \"main\"\nsha = \"{}\"\n", "1".repeat(40));
        write(work.join("tl.lock"), lock).unwrap();
        let found = consumers(&lib).unwrap();
        let found: Vec<_> = found.iter().map(|user| (&*user.project, &*user.alias, &*user.kind)).collect();
        assert_eq!(found, [("work", "shared", "pin")]);
        assert!(consumers(&work).unwrap().is_empty());
    }
}
