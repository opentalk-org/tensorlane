//! Which store belongs to a project of this machine, and what else it may read.
mod bucket;
mod local_bucket;
pub mod removal;

use std::path::{Path, PathBuf};

use async_trait::async_trait;
use tl_cli::LocalProject;
use tl_core::{Error, Result, invalid, runtime};
use tl_engine::{InputPlace, Place, ProjectStore, RemoteOpener, RemoteStore, StoreHost};

pub use bucket::{BucketConfig, bucket_at};
use local_bucket::{Settings, chosen, declared};

use crate::paths::{cache, private_dir, user_settings};

/// Settings of a checkout that Git does not track.
const LOCAL: &str = "tl.local.toml";

/// What this machine has for all stores.
pub fn host() -> Result<StoreHost> {
    let cache = cache()?;
    for dir in ["locks", "slab"] {
        private_dir(&cache.join(dir))?;
    }
    let postgres = std::env::var("TL_POSTGRES_URL").ok().filter(|url| !url.is_empty());
    Ok(StoreHost { cache, postgres })
}

/// The project that the store directory `dir` lies in. It need not exist yet, and a link counts where it is.
fn project_around(dir: &Path) -> Result<PathBuf> {
    let dir = std::path::absolute(dir).map_err(runtime)?;
    let above = dir.ancestors().skip(1).find(|dir| dir.is_dir()).unwrap_or(&dir);
    let above = above.canonicalize().map_err(runtime)?;
    Ok(tl_repo::project_root(&above).unwrap_or(above))
}

/// The store of a checkout: its directory, or the bucket that the environment, the project around the directory or
/// this user names. Everybody who asks for the same directory gets the same store.
pub fn local(dir: &Path, project: &str) -> Result<Place> {
    let settings = Settings { project: project_around(dir)?.join(LOCAL), user: user_settings()? };
    Place::of(dir, chosen(&settings)?, project)
}

/// Fails if the project has a `[bucket]` that its store would silently not use.
fn check_bucket(root: &Path, dir: &Path) -> Result<()> {
    let around = project_around(dir)?;
    if root.canonicalize().map_err(runtime)? == around {
        return Ok(());
    }
    if declared(&root.join(LOCAL))? && !declared(&around.join(LOCAL))? {
        return Err(invalid(format!(
            "[bucket] in {LOCAL} is for a store inside the project, move the store there or name the bucket in \
             TL_BUCKET: {}",
            dir.display()
        )));
    }
    Ok(())
}

pub async fn open(place: Place) -> Result<ProjectStore> {
    ProjectStore::open(place, &host()?).await
}

pub async fn of(project: &LocalProject) -> Result<ProjectStore> {
    check_bucket(&project.root, &project.store)?;
    open(local(&project.store, &project.name)?).await
}

/// Input files beside those of a project: the directory `TL_INPUT_ROOT`, and the buckets in `TL_INPUT_ORIGINS`.
pub fn inputs() -> Result<Vec<InputPlace>> {
    let mut found = Vec::new();
    if let Some(root) = std::env::var_os("TL_INPUT_ROOT") {
        let root = std::fs::canonicalize(&root)
            .map_err(|error| invalid(format!("TL_INPUT_ROOT: {error}: {}", root.display())))?;
        let prefix = url::Url::from_directory_path(&root).map_err(|()| invalid("invalid TL_INPUT_ROOT"))?;
        found.push(InputPlace::Disk { prefix: prefix.into(), root });
    }
    let origins = std::env::var("TL_INPUT_ORIGINS").unwrap_or_default();
    for origin in origins.split([',', ' ']).filter(|origin| !origin.is_empty()) {
        found.push(InputPlace::Bucket(bucket_at(origin)?));
    }
    Ok(found)
}

/// Other stores by their address, for `fetch`, `pull` and `push`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Remotes {
    /// Whoever runs this process also asks for the transfers, so the logins of this user apply.
    Local,
    /// Others name the addresses. The logins, bucket keys and files of this process are not theirs, and could open a
    /// project that they may not read, so no address is opened.
    Hosted,
}

/// An address, and the same with its scheme in lower case, in which all logins are saved.
fn address(url: &str) -> Result<(url::Url, String)> {
    // It may have a password in it, so the error does not repeat it.
    let wrong = || invalid("invalid address of a store");
    let parsed = url::Url::parse(url).map_err(|_| wrong())?;
    let (_, rest) = url.trim().split_once(':').ok_or_else(wrong)?;
    let text = format!("{}:{rest}", parsed.scheme());
    Ok((parsed, text))
}

#[async_trait]
impl RemoteOpener for Remotes {
    async fn open(&self, url: &str) -> Result<RemoteStore> {
        let (parsed, url) = address(url)?;
        if *self == Self::Hosted {
            return Err(Error::PermissionDenied(format!(
                "a hosted project has no login for other stores, fetch into a local store instead: {url}"
            )));
        }
        match parsed.scheme() {
            "file" => {
                let path = parsed.to_file_path().map_err(|()| invalid(format!("invalid address {url}")))?;
                RemoteStore::on_disk(&path, &host()?).await
            }
            "http" | "https" => {
                let unknown = || Error::PermissionDenied(format!("there is no saved login for {url}"));
                let login = tl_cli::credential(&url)?.ok_or_else(unknown)?;
                let (Some(project), Some(token)) = (&login.project, &login.token) else {
                    return Err(unknown());
                };
                RemoteStore::on_server(&login.url, project, token, login.ca.as_deref()).await
            }
            _ => RemoteStore::in_bucket(&bucket_at(&url)?).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_hosted_project_opens_no_address() {
        for url in
            ["https://h/p", "HTTPS://h/p", "http://h", "file:///tmp", "File:/tmp", "r2://b", "S3://b/p"]
        {
            let refused = Remotes::Hosted.open(url).await.err();
            assert!(matches!(refused, Some(Error::PermissionDenied(_))), "{url}: {refused:?}");
        }
    }

    #[test]
    fn a_store_uses_the_bucket_of_the_project_around_it() {
        let dir = tempfile::tempdir().unwrap();
        let top = dir.path().canonicalize().unwrap();
        let (one, two) = (top.join("one"), top.join("two"));
        for root in [&one, &two] {
            std::fs::create_dir_all(root.join(".git")).unwrap();
            std::fs::write(root.join(".git/HEAD"), "").unwrap();
            std::fs::write(root.join("tl.toml"), "").unwrap();
        }
        crate::paths::write_private(
            &one.join("private/keys"),
            b"access_key_id = \"a\"\nsecret_access_key = \"b\"",
        )
        .unwrap();
        let bucket = "[bucket]\nprovider = \"gcs\"\nbucket = \"b\"\ncredentials = \"private/keys\"\n";
        std::fs::write(one.join(LOCAL), bucket).unwrap();

        for store in [".tensorlane", "deep/state", "../one/state"] {
            let place = local(&one.join(store), "one").unwrap();
            assert_eq!(place.bucket().as_deref(), Some("gs://b/one"), "{store}");
            check_bucket(&one, &one.join(store)).unwrap();
        }
        // A link is part of the project that has it, wherever it leads.
        std::os::unix::fs::symlink(&two, one.join("link")).unwrap();
        assert!(local(&one.join("link"), "one").unwrap().bucket().is_some());

        // This needs no credentials, so their absence does not hide what is wrong.
        std::fs::remove_dir_all(one.join("private")).unwrap();
        let outside = check_bucket(&one, &two.join(".tensorlane")).unwrap_err().to_string();
        assert!(outside.contains("TL_BUCKET"), "{outside}");
        check_bucket(&two, &one.join(".tensorlane")).unwrap();
    }

    #[test]
    fn a_scheme_counts_in_any_case() {
        for (url, scheme, same) in [
            ("HTTPS://Host/v1/P", "https", "https://Host/v1/P"),
            ("File:///tmp/A", "file", "file:///tmp/A"),
            ("s3://b/P", "s3", "s3://b/P"),
        ] {
            let (parsed, text) = address(url).unwrap();
            assert_eq!((parsed.scheme(), text.as_str()), (scheme, same));
        }
        assert!(address("nowhere").is_err());
    }
}
