//! Files outside the store that a pipeline may read.
use std::path::PathBuf;
use std::sync::Arc;

use tl_core::{Result, invalid};
use tl_objects::{InputFiles, LocalObjects};

use super::bucket::Bucket;
use super::project::Place;

/// A place with input files, and how its files are named in the source.
#[derive(Clone, Debug)]
pub enum InputPlace {
    /// The project itself, whose files have relative paths.
    Project(PathBuf),
    /// A directory whose files have URLs that start with `prefix`.
    Disk { prefix: String, root: PathBuf },
    /// A prefix of a bucket, whose files have its URL.
    Bucket(Bucket),
}

/// Open input files for the store at `store`. The data of the store itself is no input: nobody could tell whether a
/// result depends on it, and collection would delete it.
pub fn input_files(places: &[InputPlace], store: &Place) -> Result<InputFiles> {
    let mut files = InputFiles::default();
    for place in places {
        files = match place {
            InputPlace::Project(root) => files.allow("", Arc::new(LocalObjects::read_only(root)?)),
            InputPlace::Disk { prefix, root } => {
                if let Place::Disk(own) = store
                    && own.canonicalize().is_ok_and(|own| own.starts_with(root) || root.starts_with(&own))
                {
                    return Err(invalid(format!("{prefix} overlaps with the store, which is no input")));
                }
                files.allow(prefix.as_str(), Arc::new(LocalObjects::read_only(root)?))
            }
            InputPlace::Bucket(bucket) => {
                let prefix = format!("{}/", bucket.location());
                if let Place::Bucket { bucket: own, .. } = store
                    && own.overlaps(bucket)
                {
                    return Err(invalid(format!("{prefix} overlaps with the store, which is no input")));
                }
                files.allow(prefix, Arc::new(bucket.open()?))
            }
        };
    }
    Ok(files)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stores::{BucketKeys, BucketService};

    fn bucket(service: BucketService, name: &str, prefix: &str) -> Bucket {
        let endpoint = format!("https://{}.example.invalid", service.scheme());
        let keys = BucketKeys { id: "id".into(), secret: "secret".into(), session: None };
        let (name, prefix) = (name.into(), prefix.into());
        Bucket { service, endpoint, region: "auto".into(), name, prefix, keys }
    }

    #[tokio::test]
    async fn local_files_and_buckets_are_inputs_side_by_side_and_the_store_is_none() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        std::fs::write(root.join("a.csv"), "x").unwrap();
        let shared = root.join("shared");
        std::fs::create_dir(&shared).unwrap();
        std::fs::write(shared.join("b.csv"), "xy").unwrap();
        let store =
            Place::Bucket { bucket: bucket(BucketService::R2, "own", "team/demo"), pointer: root.clone() };
        let places = [
            InputPlace::Project(root.clone()),
            InputPlace::Disk { prefix: "file:///shared/".into(), root: shared.clone() },
            InputPlace::Bucket(bucket(BucketService::S3, "data", "raw")),
            InputPlace::Bucket(bucket(BucketService::Gcs, "data", "")),
            InputPlace::Bucket(bucket(BucketService::R2, "own", "team/other")),
        ];
        let files = input_files(&places, &store).unwrap();
        for (uri, size) in [("a.csv", 1), ("file:///shared/b.csv", 2)] {
            let version = files.version(uri).await.unwrap();
            assert_eq!(files.size(uri, &version).await.unwrap(), size, "{uri}");
        }
        for foreign in ["s3://other/x", "r2://own/team/demo/x", "file:///etc/passwd"] {
            let refused = files.version(foreign).await;
            assert!(matches!(refused, Err(tl_core::Error::PermissionDenied(_))), "{foreign}: {refused:?}");
        }

        for prefix in ["team/demo", "team", "", "team/demo/packs"] {
            let own = InputPlace::Bucket(bucket(BucketService::R2, "own", prefix));
            assert!(input_files(&[own], &store).is_err(), "{prefix}");
        }
        let disk = InputPlace::Disk { prefix: "file:///shared/".into(), root: shared.clone() };
        assert!(input_files(&[disk], &Place::Disk(shared)).is_err());
    }
}
