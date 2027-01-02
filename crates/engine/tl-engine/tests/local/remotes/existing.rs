//! Stores that have to be there already.
use std::path::Path;

use tl_engine::{Place, ProjectStore, StoreHost};
use tl_refs::{ObjectRefs, PostgresRefs, PostgresRefsConfig, RefKeys, Refs};

use crate::rig::objects;

fn host(dir: &Path, postgres: Option<String>) -> StoreHost {
    StoreHost { cache: dir.join("cache"), postgres }
}

async fn refused(place: &Place, host: &StoreHost) -> String {
    ProjectStore::existing(place.clone(), host).await.err().expect("no store").to_string()
}

#[tokio::test]
async fn a_store_that_is_gone_is_not_made_again() {
    let dir = tempfile::tempdir().unwrap();
    let (root, host) = (dir.path().join("store"), host(dir.path(), None));
    let place = Place::Disk(root.clone());
    assert!(refused(&place, &host).await.contains("there is no store at"));
    assert!(!root.exists() && !host.cache.exists());

    let made = ProjectStore::open(place.clone(), &host).await.unwrap();
    assert_eq!(ProjectStore::existing(place.clone(), &host).await.unwrap().id, made.id);
    std::fs::remove_dir_all(&root).unwrap();
    assert!(refused(&place, &host).await.contains("there is no store at"));
    assert!(!root.exists());
}

#[tokio::test]
async fn a_directory_whose_data_is_in_a_bucket_is_not_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let (root, host) = (dir.path().join("store"), host(dir.path(), None));
    let place = Place::Disk(root.clone());
    ProjectStore::open(place.clone(), &host).await.unwrap();
    let header = root.join("store.toml");
    let text = std::fs::read_to_string(&header).unwrap();
    std::fs::write(&header, format!("bucket = \"s3://data/a\"\n{text}")).unwrap();
    let said = refused(&place, &host).await;
    assert!(said.contains("keeps its data in s3:"), "{said}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_database_without_the_refs_of_the_store_is_left_alone() {
    let Ok(url) = std::env::var("TL_TEST_PG_URL") else {
        eprintln!("skipped: TL_TEST_PG_URL is not set");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let place = Place::Disk(dir.path().join("store"));
    ProjectStore::open(place.clone(), &host(dir.path(), None)).await.unwrap();
    ObjectRefs::new(objects(dir.path())).fence("postgres").await.unwrap();
    let config = PostgresRefsConfig { url: url.clone(), max_conns: 2 };
    let database = PostgresRefs::connect(&config, objects(dir.path())).await.unwrap();
    let key = RefKeys::control("store");
    let before = database.get(&key).await.unwrap().body;
    let said = refused(&place, &host(dir.path(), Some(url))).await;
    assert!(said.contains("does not hold the refs of this store"), "{said}");
    assert_eq!(database.get(&key).await.unwrap().body, before);
}
