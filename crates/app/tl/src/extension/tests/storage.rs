//! The space of a store as the Workbench gets it.
use std::time::{Duration, SystemTime};

use tl_api::Storage;
use tl_run::{Eviction, GcPolicy};

use super::*;

/// All files below a directory.
fn files(dir: &Path) -> Vec<std::path::PathBuf> {
    let paths = std::fs::read_dir(dir).unwrap().map(|entry| entry.unwrap().path());
    paths.flat_map(|path| if path.is_dir() { files(&path) } else { vec![path] }).collect()
}

async fn usage(host: &HostOperations) -> Value {
    let said = said(host, Operation::Storage(Storage::Usage { branch: "main".into() })).await.unwrap();
    let usage = said["Storage"].clone();
    let tables = usage["tables"].as_array().unwrap();
    assert!(tables.is_sorted_by(|a, b| a["bytes"].as_u64() >= b["bytes"].as_u64()), "{usage}");
    let sum: u64 = tables.iter().map(|table| table["bytes"].as_u64().unwrap()).sum();
    assert_eq!(usage["stored"], sum + usage["other_bytes"].as_u64().unwrap(), "{usage}");
    for table in tables {
        let versions = table["versions"].as_array().unwrap().iter();
        let free: u64 = versions.map(|version| version["free_bytes"].as_u64().unwrap()).sum();
        assert_eq!(table["free_bytes"], free, "{usage}");
    }
    usage
}

fn free(usage: &Value) -> u64 {
    usage["tables"].as_array().unwrap().iter().map(|table| table["free_bytes"].as_u64().unwrap()).sum()
}

#[tokio::test]
async fn space_is_told_by_the_policy_of_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let project = checkout(dir.path()).await;
    let host = host(&project, false);
    for literal in ["[1, 2, 3]", "[4, 5]"] {
        plans::literal(&project, literal).await;
    }
    let store = dir.path().join("store");
    let pack = files(&store).into_iter().find(|path| path.extension().is_some_and(|kind| kind == "pk"));
    std::fs::write(pack.unwrap().with_file_name("orphan.pk"), [7; 5000]).unwrap();
    let old = SystemTime::now() - Duration::from_secs(2 * 86_400);
    for path in files(&store) {
        std::fs::File::options().write(true).open(path).unwrap().set_modified(old).unwrap();
    }
    let manual = usage(&host).await;
    assert_eq!((&manual["auto"], &manual["free"]["mode"]), (&Value::Null, &json!("manual")));
    assert_eq!(free(&manual), 0, "nothing gives up history: {manual}");
    assert!(manual["other"]["unused_bytes"].as_u64().unwrap() >= 5000, "{manual}");
    assert_eq!(manual["other"]["unused_objects"], manual["free"]["objects"]);
    assert_eq!(manual["free"]["bytes"], manual["other"]["unused_bytes"]);

    // The versions say that they were made just now.
    let ttl = GcPolicy { eviction: Eviction::Ttl { seconds: 0 }, ..GcPolicy::default() };
    project.store.set_retention(&ttl).await.unwrap();
    let auto = usage(&host).await;
    assert_eq!((free(&auto), &auto["free"]["mode"]), (0, &json!("auto")), "too new: {auto}");
    assert!(auto["free"]["evicted_commits"].as_u64().unwrap() > 0, "{auto}");
    assert!(auto["free"]["evicted_bytes"].as_u64().unwrap() > 0, "{auto}");

    let caller = Caller::unlimited("t", project.store.id.clone());
    let done = Engine::gc(&project.engine, &caller, tl_types::GcMode::Auto, false, &ttl).await.unwrap();
    let after = usage(&host).await;
    let collection = &after["collections"][0];
    assert_eq!((&collection["mode"], &collection["compacted_packs"]), (&json!("auto"), &json!(0)));
    assert_eq!(collection["deleted_objects"], done.deleted_objects);
    assert_eq!(collection["deleted_bytes"], done.deleted_bytes);
    assert_eq!(auto["free"]["bytes"], done.deleted_bytes, "what it said before");
}
