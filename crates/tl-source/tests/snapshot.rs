use tl_core::Error;
use tl_source::{InMemoryVfs, Vfs};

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
