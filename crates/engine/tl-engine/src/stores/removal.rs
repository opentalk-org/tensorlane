//! Deleting a store: what there is, and deleting exactly that. Secrets stay, with the header that names the store
//! which their encryption belongs to.
use std::fs;
use std::path::Path;

use tl_core::{Digest, Error, Hash, Map, Result, invalid, runtime};
use tl_refs::{ObjectRefs, RefKeys, Refs, RefsBackend};
use tl_run::RunId;
use tl_tables::decode_cbor;
use tl_types::{RunRecord, RunStatus};

use super::documents::is_build;
use super::header::HEADER;
use super::place::{ORIGINS, Place};
use super::project::{Attached, ProjectStore, StoreHost};

/// What the refs of a store say while it is deleted. Nobody can write them then.
pub(super) const REMOVED: &str = "removed";
/// The only things that a store has.
const KINDS: [&str; 11] =
    ["blobs", "builds", "commits", "git", "inbox", "manifests", "packs", "refs", "shared", ORIGINS, HEADER];
const PAGE: usize = 1000;
/// Rounds of deletion. Each one has to make progress, and more than one is only needed after an error.
const ROUNDS: usize = 16;
/// A run without a sign of life for this long has died.
const SILENT_MS: u64 = 60_000;

/// What a store has.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Census {
    pub files: u64,
    pub bytes: u64,
    pub commits: u64,
    pub branches: u64,
    /// Runs whose source the store has.
    pub runs: u64,
    pub active: Vec<RunId>,
    /// Changes with everything that somebody writes or deletes.
    pub print: Hash,
}

/// Everything in the objects of a store.
struct Listing {
    keys: Vec<String>,
    bytes: u64,
    print: Hash,
}

impl Listing {
    async fn of(store: &ProjectStore) -> Result<Self> {
        let mut print = Digest::new("store-removal-v2");
        print.add(store.id.0.as_bytes());
        let (mut keys, mut bytes) = (Vec::new(), 0_u64);
        loop {
            let page = store.objects().list("", keys.last().map(String::as_str), PAGE).await?;
            let more = page.len() == PAGE;
            for entry in page {
                print.add(entry.key.as_bytes());
                print.add(&entry.len.to_be_bytes());
                print.add(&entry.modified_ms.to_be_bytes());
                bytes = bytes.saturating_add(entry.len);
                keys.push(entry.key);
            }
            if !more {
                return Ok(Self { keys, bytes, print: print.finish() });
            }
        }
    }

    fn count(&self, kind: &str) -> u64 {
        self.keys.iter().filter(|key| key.split('/').next() == Some(kind)).count() as u64
    }

    /// Fail if somebody else keeps files here.
    fn check_own(&self) -> Result<()> {
        let foreign = self.keys.iter().find(|key| {
            let kind = key.split('/').next().unwrap_or_default();
            !KINDS.contains(&kind)
                || (key.contains('/') == (kind == HEADER))
                || (kind == "builds" && !is_build(key))
        });
        match foreign {
            Some(key) => Err(invalid(format!("{key} is no part of a store, move it away first"))),
            None => Ok(()),
        }
    }
}

/// The directory of a store is one of its own, and no way into another one.
fn check_directory(place: &Place) -> Result<()> {
    let dir = place.dir();
    let kind = fs::symlink_metadata(dir).map_err(|error| runtime(format!("{error}: {}", dir.display())))?;
    if kind.is_dir() {
        Ok(())
    } else {
        Err(invalid(format!("a link or a file stands in for the directory of the store: {}", dir.display())))
    }
}

/// Every ref below `prefix` that is there.
async fn bodies(refs: &dyn Refs, prefix: &str) -> Result<Map<String, bytes::Bytes>> {
    let (mut found, mut after) = (Map::new(), None::<String>);
    loop {
        let page = refs.list(prefix, after.as_deref(), PAGE).await?;
        let more = page.len() == PAGE;
        after = page.last().map(|entry| entry.key.clone());
        found.extend(page.into_iter().filter_map(|entry| Some((entry.key, entry.state.body?))));
        if !more {
            return Ok(found);
        }
    }
}

impl ProjectStore {
    /// Open a store to delete it, or the rest of one. `None` if there is none.
    pub async fn open_to_remove(place: Place, host: &StoreHost) -> Result<Option<Self>> {
        if place.known()?.is_none() {
            return Ok(None);
        }
        check_directory(&place)?;
        let Attached { store, moved } = Self::attach(place.clone(), host).await?;
        // Only the usual way knows the other places of refs.
        let partly = moved.as_deref() == Some(REMOVED.as_bytes());
        if partly { Ok(Some(store)) } else { Self::open(place, host).await.map(Some) }
    }

    /// Keys that hold secrets, and the header that names the store they belong to.
    async fn kept(&self) -> Result<Vec<String>> {
        let key = RefKeys::control("secrets");
        let kept = self.refs().get(&key).await?.body.is_some();
        Ok(if kept { vec![key, HEADER.to_owned()] } else { Vec::new() })
    }

    /// Runs that somebody works on.
    async fn active(&self) -> Result<Vec<RunId>> {
        let now = self.objects().server_time_ms().await?;
        let mut found = Vec::new();
        for body in bodies(&**self.refs(), RefKeys::runs()).await?.into_values() {
            let record: RunRecord = decode_cbor(&body)?;
            if record.status == RunStatus::Active && now.saturating_sub(record.heartbeat_ms) < SILENT_MS {
                found.push(record.run_id);
            }
        }
        Ok(found)
    }

    /// What `remove` would delete, or `None` if only secrets are left. Fails if other files are among it.
    pub async fn census(&self) -> Result<Option<Census>> {
        let listing = Listing::of(self).await?;
        listing.check_own()?;
        let kept = self.kept().await?;
        if listing.keys.iter().all(|key| kept.contains(key) || key == HEADER) {
            return Ok(None);
        }
        let count = async |prefix: &str| bodies(&**self.refs(), prefix).await.map(|refs| refs.len() as u64);
        Ok(Some(Census {
            files: listing.keys.len() as u64,
            bytes: listing.bytes,
            commits: listing.count("commits"),
            branches: count(RefKeys::heads()).await?,
            runs: count(&RefKeys::git("")).await?,
            active: self.active().await?,
            print: listing.print,
        }))
    }

    /// Delete everything but secrets. `confirmed` is the `print` of the census that somebody has seen: anything
    /// that is not in there stops this before the first deletion. After an interruption, another census and
    /// another call finish it.
    pub async fn remove(&self, confirmed: &str) -> Result<()> {
        if self.backend == RefsBackend::Postgres {
            return Err(invalid(
                "the refs of this store are in PostgreSQL, move them with tl store migrate-refs --to object \
                 first",
            ));
        }
        check_directory(&self.place)?;
        let seen = Listing::of(self).await?;
        seen.check_own()?;
        if seen.print != confirmed {
            return Err(Error::PlanStale);
        }
        let own = ObjectRefs::new(self.objects().clone());
        own.fence(REMOVED).await?;
        // The fence changes every ref, but nothing may have come or gone since the look at the store.
        let fence = RefKeys::migrated_to();
        let mut left = Listing::of(self).await?;
        left.keys.retain(|key| key != fence);
        let same = left.keys.iter().eq(seen.keys.iter().filter(|key| *key != fence));
        if !same || !self.active().await?.is_empty() {
            self.reopen_refs().await?;
            return Err(Error::PlanStale);
        }
        let kept = self.kept().await?;
        self.clear(left.keys, &kept).await?;
        // The header names the store that the rest belongs to, so it has to outlive all of it.
        self.objects().delete_batch(&[fence.to_owned()]).await?;
        if kept.is_empty() {
            self.objects().delete_batch(&[HEADER.to_owned()]).await?;
            self.forget()?;
        }
        if let Place::Disk(dir) = &self.place {
            prune(dir)?;
        }
        let caches = [self.host().slabs().join(&self.id.0), self.host().locks(&self.id)];
        for dir in caches.into_iter().chain([self.place.origins()]) {
            if dir.exists() {
                fs::remove_dir_all(dir).map_err(runtime)?;
            }
        }
        Ok(())
    }

    /// Delete `keys` and whatever else a check then still finds, but neither the header nor the fence.
    async fn clear(&self, mut keys: Vec<String>, kept: &[String]) -> Result<()> {
        let stays = |key: &String| key == HEADER || key == RefKeys::migrated_to() || kept.contains(key);
        let mut before = usize::MAX;
        for _ in 0..ROUNDS {
            keys.retain(|key| !stays(key));
            if keys.is_empty() {
                return Ok(());
            }
            if keys.len() >= before {
                break;
            }
            before = keys.len();
            // Branches go first, so that what is left after a crash never looks like a complete store.
            keys.sort_by_key(|key| !key.starts_with(RefKeys::heads()));
            for page in keys.chunks(PAGE) {
                self.objects().delete_batch(page).await?;
            }
            keys = Listing::of(self).await?.keys;
        }
        Err(runtime(format!("{} files of the store cannot be deleted, such as {}", keys.len(), keys[0])))
    }

    /// Forget which bucket the directory of the store points to.
    fn forget(&self) -> Result<()> {
        let pointer = self.place.dir().join(HEADER);
        match fs::remove_file(pointer) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(runtime(error)),
            _ => Ok(()),
        }
    }
}

/// Delete the directories in `dir` that have no files left.
fn prune(dir: &Path) -> Result<()> {
    for entry in fs::read_dir(dir).map_err(runtime)? {
        let entry = entry.map_err(runtime)?;
        if entry.file_type().map_err(runtime)?.is_dir() {
            prune(&entry.path())?;
            // Fails for those that still hold something.
            let _used = fs::remove_dir(entry.path());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use tl_repo::GitRepository;
    use tl_tables::encode_cbor;

    async fn store(dir: &Path) -> ProjectStore {
        let host = StoreHost { cache: dir.join("cache"), postgres: None };
        let store = ProjectStore::open(Place::Disk(dir.join("store")), &host).await.unwrap();
        put(&store, &RefKeys::head("main")).await;
        store
    }

    async fn put(store: &ProjectStore, key: &str) {
        assert!(store.refs().cas(key, None, Some(Bytes::from_static(b"x"))).await.unwrap());
    }

    async fn print(store: &ProjectStore) -> Hash {
        store.census().await.unwrap().unwrap().print
    }

    #[tokio::test]
    async fn only_what_was_confirmed_is_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(dir.path()).await;
        let old = print(&store).await;
        put(&store, &RefKeys::tag("late")).await;
        assert_eq!(store.remove(&old).await, Err(Error::PlanStale));
        // The refusal leaves a store that works.
        put(&store, &RefKeys::tag("later")).await;
        GitRepository::init_sources(&store.place.origins().join("1")).unwrap();

        let notes = dir.path().join("store/notes.txt");
        fs::write(&notes, "mine").unwrap();
        assert!(store.census().await.is_err());
        fs::remove_file(notes).unwrap();
        store.remove(&print(&store).await).await.unwrap();
        assert_eq!(fs::read_dir(dir.path().join("store")).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn executables_of_operations_are_part_of_a_store() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(dir.path()).await;
        let before = store.census().await.unwrap().unwrap();
        store.put_build("x86_64-linux-gnu", "abc", Bytes::from_static(b"12345")).await.unwrap();
        assert!(dir.path().join("store/builds/rust/x86_64-linux-gnu/abc").is_file());
        let census = store.census().await.unwrap().unwrap();
        assert_eq!((census.files, census.bytes), (before.files + 1, before.bytes + 5));
        assert_eq!(store.remove(&before.print).await, Err(Error::PlanStale));

        // Anything else there belongs to somebody, who has to move it away first.
        let builds = dir.path().join("store/builds");
        for name in [
            "unrelated.txt",
            "rust/notes",
            "rust/x86_64-linux-gnu/notes.txt",
            "rust/x86_64-linux-gnu/abc.d/x",
            "python/x86_64-linux-gnu/abc",
        ] {
            let foreign = builds.join(name);
            fs::create_dir_all(foreign.parent().unwrap()).unwrap();
            fs::write(&foreign, "mine").unwrap();
            let error = store.census().await.unwrap_err().to_string();
            assert!(error.contains(&format!("builds/{name} is no part of a store")), "{error}");
            assert!(store.remove(&census.print).await.is_err() && foreign.is_file(), "{name}");
            fs::remove_file(foreign).unwrap();
        }
        store.remove(&print(&store).await).await.unwrap();
        assert_eq!(fs::read_dir(dir.path().join("store")).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn every_active_run_counts_and_stops_the_removal() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(dir.path()).await;
        let now = store.objects().server_time_ms().await.unwrap();
        for i in 0..PAGE + 1 {
            let last = i == PAGE;
            let status = if last { RunStatus::Active } else { RunStatus::Succeeded };
            let run_id = format!("{i:05}");
            let run = RunRecord { run_id: run_id.clone(), status, heartbeat_ms: now, ..RunRecord::default() };
            let body = Some(Bytes::from(encode_cbor(&run).unwrap()));
            assert!(store.refs().cas(&RefKeys::run(&run_id), None, body).await.unwrap());
        }
        let census = store.census().await.unwrap().unwrap();
        assert_eq!(census.active, [format!("{PAGE:05}")]);
        assert_eq!(store.remove(&census.print).await, Err(Error::PlanStale));
        assert!(store.refs().get(&RefKeys::head("main")).await.unwrap().body.is_some());
    }

    #[tokio::test]
    async fn secrets_stay_and_an_interrupted_removal_can_be_finished() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(dir.path()).await;
        put(&store, &RefKeys::control("secrets")).await;
        // As after a crash behind the fence.
        ObjectRefs::new(store.objects().clone()).fence(REMOVED).await.unwrap();
        let (place, host) = (store.place.clone(), store.host().clone());
        assert!(ProjectStore::open(place.clone(), &host).await.is_err(), "half a store is no store");
        let rest = ProjectStore::open_to_remove(place.clone(), &host).await.unwrap().unwrap();
        rest.remove(&print(&rest).await).await.unwrap();
        let again = ProjectStore::open(place, &host).await.unwrap();
        assert_eq!(again.id, store.id);
        assert!(again.refs().get(&RefKeys::control("secrets")).await.unwrap().body.is_some());
        assert_eq!(again.census().await.unwrap(), None);
        put(&again, &RefKeys::head("new")).await;
    }

    #[tokio::test]
    async fn a_link_to_a_store_is_not_followed() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(dir.path()).await;
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(dir.path().join("store"), &link).unwrap();
        assert!(ProjectStore::open_to_remove(Place::Disk(link), store.host()).await.is_err());
    }
}
