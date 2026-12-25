use std::cell::Cell;
use tl_core::{Error, Result};
use tl_source::{InMemoryVfs, Snapshot, Vfs};

#[test]
fn snapshot_reads_only_repository_relative_sources() {
    let mut snapshot = InMemoryVfs::default();
    snapshot.add("@dep/models.tlane", "let x = [1]");
    snapshot.add("ops/data.bin", [0xff]);
    assert_eq!(snapshot.paths(), ["@dep/models.tlane", "ops/data.bin"]);
    assert_eq!(snapshot.text("@dep/models.tlane").unwrap(), "let x = [1]");
    assert_eq!(snapshot.read("ops/data.bin").unwrap(), [0xff]);
    assert!(matches!(snapshot.text("ops/data.bin"), Err(Error::Definition(_))));
    assert!(matches!(snapshot.text("missing"), Err(Error::NotFound(_))));
    assert!(matches!(snapshot.read("../private"), Err(Error::Definition(_))));
}

#[test]
fn snapshot_reads_listed_files_lazily_and_caches_failures() -> Result<()> {
    struct Files {
        paths: Vec<String>,
        reads: Cell<usize>,
    }
    impl Vfs for Files {
        fn paths(&self) -> Vec<String> {
            self.paths.clone()
        }
        fn read(&self, path: &str) -> Result<Vec<u8>> {
            self.reads.set(self.reads.get() + 1);
            match path {
                "z" => Ok(vec![42]),
                "missing" => Err(Error::NotFound(path.into())),
                _ => panic!("unexpected read of {path}"),
            }
        }
    }
    let mut files = Files { paths: vec!["z".into(), "unused".into(), "missing".into()], reads: Cell::new(0) };
    let snapshot = Snapshot::new(&files)?;
    let index = snapshot.index("z")?;
    assert_eq!(files.reads.get(), 0);
    for _ in 0..2 {
        assert_eq!(snapshot.bytes("z")?, [42]);
        assert!(matches!(snapshot.text("missing"), Err(Error::NotFound(_))));
        assert!(matches!(snapshot.bytes("hidden"), Err(Error::NotFound(_))));
    }
    assert_eq!(snapshot.into_loaded().collect::<Vec<_>>(), [("z".into(), index, vec![42])]);
    assert_eq!(files.reads.get(), 2);
    files.paths.push("z".into());
    assert!(matches!(Snapshot::new(&files), Err(Error::Definition(_))));
    Ok(())
}
