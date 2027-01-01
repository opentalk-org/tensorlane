//! Where a node finds the store of its server: by itself, or else through the server.
use std::path::{Path, PathBuf};

use tl_cli::Endpoint;
use tl_core::{Error, Result, digest, invalid};
use tl_engine::{Place, ProjectStore};
use tl_repo::GitRepository;
use tl_run::StoreId;

use crate::paths::{cache, private_dir};
use crate::serve::cluster::Welcome;
use crate::store::bucket_at;

/// Where this node keeps what belongs to a store. The server chose its ID, which is no path.
fn place(id: &StoreId) -> Result<PathBuf> {
    Ok(cache()?.join("nodes").join(&digest("node-store-v1", [&id.0])[..32]))
}

/// `place` if it has the store, or why this node has to go another way. Nothing is written there.
async fn usable(place: Place, store: &StoreId) -> Result<std::result::Result<Place, String>> {
    Ok(match place.stored().await {
        Ok(Some(found)) if found == *store => Ok(place),
        Ok(Some(_)) => Err("another store is there".into()),
        Ok(None) => Err("there is no store".into()),
        Err(Error::PermissionDenied(why)) => Err(why),
        Err(error) => return Err(error),
    })
}

/// Where this node reaches the store by itself, or why it cannot. A mistake in the settings is an error.
async fn direct(location: &str, store: &StoreId, own: &Path) -> Result<std::result::Result<Place, String>> {
    let place = if location.contains("://") {
        match bucket_at(location) {
            Ok(bucket) => Place::Bucket { bucket, pointer: own.join("store") },
            Err(Error::NotFound(why)) => return Ok(Err(why)),
            Err(error) => return Err(error),
        }
    } else {
        // The directory is one of the server, and here it may be missing or belong to somebody else.
        if let Err(error) = std::fs::read_dir(location) {
            return Ok(Err(format!("{error}: {location}")));
        }
        Place::Disk(location.into())
    };
    Ok(usable(place, store).await?.map_err(|why| format!("{why}: {location}")))
}

/// What `TL_OBJECT_PROXY` says: 1 to always go through the server, 0 to never do that, and else only if needed.
fn proxy_setting(value: Option<&str>) -> Result<Option<bool>> {
    match value {
        None | Some("") => Ok(None),
        Some("0") => Ok(Some(false)),
        Some("1") => Ok(Some(true)),
        Some(other) => Err(invalid(format!("expected TL_OBJECT_PROXY as 0 or 1, not {other}"))),
    }
}

/// The store through the server.
async fn proxied(welcome: &Welcome, join: &Endpoint, own: &Path) -> Result<ProjectStore> {
    let token = join.token.as_deref().ok_or_else(|| invalid("the credential has no token"))?;
    let (dir, host) = (own.join("proxy"), crate::store::host()?);
    private_dir(&dir)?;
    ProjectStore::on_server(&join.url, &welcome.project, token, join.ca.as_deref(), &dir, &host).await
}

pub async fn open(welcome: &Welcome, join: &Endpoint) -> Result<(PathBuf, ProjectStore)> {
    let own = place(&welcome.store)?;
    private_dir(&own)?;
    let proxy = proxy_setting(std::env::var("TL_OBJECT_PROXY").ok().as_deref())?;
    let store = if proxy == Some(true) {
        proxied(welcome, join, &own).await?
    } else {
        match direct(&welcome.location, &welcome.store, &own).await? {
            Ok(place) => crate::store::open(place).await?,
            Err(why) if proxy == Some(false) => {
                return Err(invalid(format!("TL_OBJECT_PROXY=0, but this node cannot use the store: {why}")));
            }
            Err(why) => {
                eprintln!("using the store of {} through its server: {why}", welcome.project);
                proxied(welcome, join, &own).await?
            }
        }
    };
    if store.id != welcome.store {
        return Err(invalid("this is not the store that the server means"));
    }
    // Code arrives through the store.
    let source = own.join("source.git");
    if !source.exists() {
        GitRepository::init_sources(&source)?;
    }
    Ok((source, store))
}

#[cfg(test)]
mod tests {
    use tl_engine::{Bucket, BucketKeys, BucketService, StoreHost};

    use std::sync::Arc;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    #[test]
    fn a_server_cannot_choose_where_a_node_writes() {
        let nodes = cache().unwrap().join("nodes");
        for id in ["../../.ssh", "/etc", "s1"] {
            let place = place(&StoreId(id.into())).unwrap();
            assert_eq!(place.parent(), Some(nodes.as_path()), "{id}");
            assert!(!place.to_string_lossy().contains(".."), "{id}");
        }
    }

    #[tokio::test]
    async fn a_store_is_only_direct_where_it_is() {
        let dir = tempfile::tempdir().unwrap();
        let (store, own) = (dir.path().join("store"), dir.path().join("own"));
        let id = StoreId("0".repeat(32));
        let at = async |id: &StoreId| direct(store.to_str().unwrap(), id, &own).await.unwrap();
        assert!(at(&id).await.is_err(), "there is no such directory");
        std::fs::create_dir(&store).unwrap();
        assert!(at(&id).await.unwrap_err().contains("no store"));
        assert_eq!(std::fs::read_dir(&store).unwrap().count(), 0, "looking makes none");
        let host = StoreHost { cache: dir.path().join("cache"), postgres: None };
        let made = ProjectStore::open(Place::Disk(store.clone()), &host).await.unwrap();
        assert!(matches!(at(&made.id).await, Ok(Place::Disk(_))));
        assert!(at(&id).await.unwrap_err().contains("another store"));
        std::fs::write(store.join("store.toml"), "broken").unwrap();
        assert!(
            direct(store.to_str().unwrap(), &id, &own).await.is_err(),
            "a broken store is no missing one"
        );
        for mistake in ["unknown://bucket/prefix", "s3://user:secret@bucket/a", "s3://"] {
            assert!(direct(mistake, &id, &own).await.is_err(), "{mistake}");
        }
    }

    /// A bucket whose service gives this answer to everything, and the methods that it was asked with.
    async fn bucket(answer: String) -> (Bucket, Arc<std::sync::Mutex<Vec<String>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let asked = Arc::<std::sync::Mutex<Vec<String>>>::default();
        let seen = asked.clone();
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") {
                    head.push(stream.read_u8().await.unwrap());
                }
                let method = String::from_utf8(head).unwrap().split(' ').next().unwrap().to_owned();
                seen.lock().unwrap().push(method);
                stream.write_all(answer.as_bytes()).await.unwrap();
            }
        });
        let keys = BucketKeys { id: "id".into(), secret: "secret".into(), session: None };
        let (service, name, prefix) = (BucketService::S3, "data".into(), "p".into());
        (Bucket { service, endpoint, region: "us-east-1".into(), name, prefix, keys }, asked)
    }

    #[tokio::test]
    async fn a_bucket_without_the_store_stays_as_it_is() {
        let id = |digit: &str| StoreId(format!("0190{}", digit.repeat(28)));
        let answer = |status: &str, body: &str| {
            let len = body.len();
            format!(
                "HTTP/1.1 {status}\r\netag: \"v\"\r\ncontent-length: {len}\r\nconnection: close\r\n\r\n{body}"
            )
        };
        let header = format!("store_id = \"{}\"\nversion = 2\nblock_rows = 65536\n", id("1").0);
        let cases = [
            (answer("404 Not Found", ""), Some("no store")),
            (answer("403 Forbidden", ""), Some("403")),
            (answer("200 OK", &header), None),
        ];
        for (answer, why) in cases {
            let (bucket, asked) = bucket(answer).await;
            let place = Place::Bucket { bucket, pointer: "/nowhere/store".into() };
            match (usable(place.clone(), &id("1")).await.unwrap(), why) {
                (Ok(_), None) => {
                    let other = usable(place, &id("2")).await.unwrap().unwrap_err();
                    assert!(other.contains("another store"), "{other}");
                }
                (Err(said), Some(why)) => assert!(said.contains(why), "{said}"),
                (found, why) => panic!("{found:?} instead of {why:?}"),
            }
            assert!(asked.lock().unwrap().iter().all(|method| method == "GET"), "{asked:?}");
        }
    }

    #[test]
    fn the_proxy_is_asked_for_ruled_out_or_a_fallback() {
        let said = [None, Some(""), Some("0"), Some("1")].map(|value| proxy_setting(value).unwrap());
        assert_eq!(said, [None, None, Some(false), Some(true)]);
        assert!(proxy_setting(Some("yes")).is_err());
    }
}
