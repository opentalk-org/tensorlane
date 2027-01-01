//! Other stores by their place, for `fetch`, `pull` and `push`, and what a server hands out of its own.
use std::path::Path;
use std::sync::Arc;

use serde::de::IgnoredAny;
use tl_core::{Error, Result, invalid};
use tl_objects::{HttpObjects, Objects};
use tl_refs::{ObjectRefs, RefKeys, Refs, RefsBackend};
use tl_run::StoreId;
use tl_tables::{decode_cbor, is_committed};
use tl_types::RefEnvelope;

use super::bucket::Bucket;
use super::documents::is_build;
use super::header::{HEADER, Header};
use super::place::directory;
use super::project::{ProjectStore, StoreHost};
use crate::RemoteStore;
use crate::migrate::home;

/// Whether another store may read this object to fetch or pull a branch: branches, the data and sources behind them,
/// which store this is and where its refs are. Secrets, tokens and runs stay out.
pub fn is_upstream(key: &str) -> bool {
    is_committed(key)
        || key == HEADER
        || key == RefKeys::migrated_to()
        || key.starts_with(RefKeys::heads())
        || key.starts_with(&RefKeys::git(""))
}

fn missing(place: &str) -> Error {
    Error::NotFound(format!("there is no store at {place}"))
}

impl ProjectStore {
    /// The store of a project that `tl server` serves at `https://host`, for a node that it lets in. This machine keeps
    /// what belongs to the store in `dir`.
    pub async fn on_server(
        server: &str,
        project: &str,
        token: &str,
        ca: Option<&[u8]>,
        dir: &Path,
        host: &StoreHost,
    ) -> Result<Self> {
        let objects = HttpObjects::new(server, project, token, ca)?;
        Self::over(Arc::new(objects), dir, host).await
    }

    /// Whether a worker in the cluster of a store may read this object through the server. It needs about all that a
    /// store has, but never what is below `refs/control/`. Kinds are named one by one, so that a new one stays out until
    /// somebody thought about it.
    pub fn peers_read(key: &str) -> bool {
        let kept = [RefKeys::tags(), RefKeys::pins(), &RefKeys::share("")];
        [HEADER, RefKeys::migrated_to(), RefKeys::config()].contains(&key)
            || is_build(key)
            || kept.iter().any(|kind| key.starts_with(kind))
            || Self::peers_create(key)
            || Self::peers_swap(key)
    }

    /// Whether such a worker may add this object. It never changes afterwards.
    pub fn peers_create(key: &str) -> bool {
        is_committed(key) || key.starts_with(RefKeys::inboxes())
    }

    /// Whether such a worker may replace the version of this ref that it knows.
    pub fn peers_swap(key: &str) -> bool {
        let refs = [
            RefKeys::heads(),
            RefKeys::runs(),
            RefKeys::failures(),
            RefKeys::peers(),
            &RefKeys::actor(""),
            &RefKeys::pending_blob(""),
            &RefKeys::git(""),
        ];
        key == RefKeys::cache_units() || refs.iter().any(|kind| key.starts_with(kind))
    }

    /// Whether such a worker may give this ref such a content. A branch stays: removing one writes a ref without a body.
    pub fn peers_keep(key: &str, content: &[u8]) -> bool {
        let kept = || decode_cbor::<RefEnvelope<IgnoredAny>>(content).is_ok_and(|entry| entry.body.is_some());
        !key.starts_with(RefKeys::heads()) || kept()
    }

    /// Whether such a worker may delete this object: only what lasts no longer than a run.
    pub fn peers_delete(key: &str) -> bool {
        [RefKeys::peers(), RefKeys::runs(), RefKeys::inboxes()].iter().any(|kind| key.starts_with(kind))
    }

    /// Whether such a worker may ask for a list of what begins with `prefix`. It then sees only what it may read.
    pub fn lists_for_peers(prefix: &str) -> bool {
        !prefix.starts_with(RefKeys::control("").trim_end_matches('/'))
    }
}

impl RemoteStore {
    /// The store directory at `path`, or that of the project there.
    pub async fn on_disk(path: &Path, host: &StoreHost) -> Result<Self> {
        let place = path.display().to_string();
        for root in [&path.join(".tensorlane"), path] {
            if let Some(header) = Header::read(&root.join(HEADER))? {
                if let Some(bucket) = header.bucket {
                    return Err(invalid(format!("the data of {place} is in {bucket}, use that address")));
                }
                let id = StoreId(header.store_id);
                let objects = directory(root, host, &id)?;
                return Self::over(&place, Arc::new(objects), id).await;
            }
        }
        Err(missing(&place))
    }

    pub async fn in_bucket(bucket: &Bucket) -> Result<Self> {
        Self::identified(&bucket.location(), Arc::new(bucket.open()?)).await
    }

    /// The store of a project that `tl server` serves at `https://host`. It is read-only.
    pub async fn on_server(server: &str, project: &str, token: &str, ca: Option<&[u8]>) -> Result<Self> {
        let objects = HttpObjects::new(server, project, token, ca)?;
        Self::identified(&format!("{server}/{project}"), Arc::new(objects)).await
    }

    async fn identified(place: &str, objects: Arc<dyn Objects>) -> Result<Self> {
        let (header, _) = objects.get(HEADER).await?.ok_or_else(|| missing(place))?;
        let id = StoreId(Header::parse(&header)?.store_id);
        Self::over(place, objects, id).await
    }

    async fn over(place: &str, objects: Arc<dyn Objects>, id: StoreId) -> Result<Self> {
        let refs = ObjectRefs::new(objects.clone());
        match home(refs.get(RefKeys::migrated_to()).await?.body.as_deref()) {
            Some(RefsBackend::Object) => Ok(Self { objects, refs: Arc::new(refs), store_id: Some(id) }),
            Some(RefsBackend::Postgres) => {
                Err(invalid(format!("the refs of {place} are in PostgreSQL, which only its own hosts reach")))
            }
            None => Err(invalid(format!("the store at {place} is closed"))),
        }
    }
}

#[test]
fn a_worker_reaches_a_store_but_not_its_secrets() {
    // Read, create, swap and delete.
    let may = |key: &str| {
        let (read, create) = (ProjectStore::peers_read(key), ProjectStore::peers_create(key));
        [read, create, ProjectStore::peers_swap(key), ProjectStore::peers_delete(key)]
    };
    for key in tl_tables::git_pack_keys("0a") {
        assert_eq!(may(&key), [true, true, false, false], "{key}");
    }
    assert_eq!(may(&RefKeys::inbox("main")), [true, true, false, true]);
    for key in [RefKeys::peer("node-1"), RefKeys::run("r")] {
        assert_eq!(may(&key), [true, false, true, true], "{key}");
    }
    let lasting = [RefKeys::head("main"), RefKeys::failed("r"), RefKeys::actor("a"), RefKeys::git("r")];
    for key in lasting.iter().map(String::as_str).chain([RefKeys::cache_units()]) {
        assert_eq!(may(key), [true, false, true, false], "{key}");
    }
    let build = super::documents::build_key("x86_64-unknown-linux-gnu", &"0".repeat(64)).unwrap();
    let kept = [build, RefKeys::tag("v1"), RefKeys::pin("p"), RefKeys::share("s")];
    let fixed = [HEADER, RefKeys::config(), RefKeys::migrated_to()];
    for key in kept.iter().map(String::as_str).chain(fixed) {
        assert_eq!(may(key), [true, false, false, false], "{key}");
    }
    let control = RefKeys::control("");
    let bare = control.trim_end_matches('/');
    let other = format!("{}other", RefKeys::all());
    let secret = RefKeys::control("secrets");
    for key in [&secret, &control, bare, &secret.replace("control", "Control"), &other, "builds/x", "x", ""] {
        assert_eq!(may(key), [false; 4], "{key}");
    }
    for prefix in [&secret, &control, bare] {
        assert!(!ProjectStore::lists_for_peers(prefix), "{prefix}");
    }
    assert!(ProjectStore::lists_for_peers("") && ProjectStore::lists_for_peers(RefKeys::all()));
}
