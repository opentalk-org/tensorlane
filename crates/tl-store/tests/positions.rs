use tl_storage::Local;
use tl_store::Store;
use tl_work::UnitKey;
#[test]
fn work_pages_survive_restart_and_bind_counts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let (fs, _) = Local::open(dir.path().join("objects"), 1, 1024).unwrap();
    let store = Store::create(&path, fs.clone()).unwrap();
    let mut root =
        store.index_changes((0..400).map(|i| (UnitKey::Chunk(format!("{i:016x}")), vec![i, i + 2]))).unwrap();
    drop(store);
    let s = Store::open(&path, fs).unwrap();
    let _unit = &s.changes(&root, 399, 4).unwrap()[0];
    assert_eq!(s.positions(&root, 399, 0).unwrap(), [399, 401]);
    assert!(s.stats().pages_read < 24);
    root.rows += 1;
    assert!(s.changes(&root, 0, 1).is_err());
}
