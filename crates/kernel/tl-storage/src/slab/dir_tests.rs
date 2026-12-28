//! Who may open and change the files of a slab.
use std::fs::{self, Permissions};
use std::os::unix::fs::{PermissionsExt, symlink};

use super::tests::{admit, cached, config, open, value};
use super::*;

#[test]
fn symbolic_links_in_the_cache_are_not_followed() {
    let outside = tempfile::tempdir().unwrap();
    let victim = outside.path().join("victim");
    let untouched = vec![7; 1 << 20];
    fs::write(&victim, &untouched).unwrap();
    for name in ["store", "store/writer.lock", "store/slab_0.bin", "store/slab_3.bin"] {
        let dir = tempfile::tempdir().unwrap();
        let link = dir.path().join(name);
        if name == "store" {
            symlink(outside.path(), &link).unwrap();
        } else {
            fs::create_dir(dir.path().join("store")).unwrap();
            symlink(&victim, &link).unwrap();
        }
        assert!(Slab::open(&config(&dir, 4)).is_err(), "{name}");
    }
    assert_eq!(fs::read(&victim).unwrap(), untouched);
    assert_eq!(fs::read_dir(outside.path()).unwrap().count(), 1);
}

#[test]
fn the_cache_directory_itself_may_be_a_link() {
    let (dir, real) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    symlink(real.path(), dir.path().join("link")).unwrap();
    let config = SlabConfig { dir: dir.path().join("link"), ..config(&dir, 4) };
    assert!(Slab::open(&config).unwrap().is_some());
    assert!(real.path().join("store/slab_0.bin").is_file());
}

#[test]
fn only_regular_files_are_used() {
    for name in ["writer.lock", "slab_0.bin"] {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("store").join(name)).unwrap();
        assert!(Slab::open(&config(&dir, 4)).is_err(), "directory {name}");

        // Without a peer, opening a pipe would wait forever.
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("store")).unwrap();
        let mode = rustix::fs::Mode::from_raw_mode(0o600);
        let path = dir.path().join("store").join(name);
        rustix::fs::mknodat(rustix::fs::CWD, &path, rustix::fs::FileType::Fifo, mode, 0).unwrap();
        assert!(Slab::open(&config(&dir, 4)).is_err(), "pipe {name}");
    }
}

#[test]
fn a_secondary_process_never_creates_or_truncates_files() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    let first = open(&dir, 8);
    let old = value(0, 40_000);
    admit(&first, &old, SlabTier::Pin);
    first.writer.lock().unwrap().as_mut().unwrap().commit(&first.ring).unwrap();
    fs::remove_file(store.join("slab_3.bin")).unwrap();
    fs::write(store.join("slab_2.bin"), vec![0; 640 << 10]).unwrap();

    let second = open(&dir, 4);
    assert!(second.writer.lock().unwrap().is_none());
    assert!(cached(&second, &old));
    assert!(second.ring.write(0, 0, b"x").is_err());
    assert!(!store.join("slab_3.bin").exists());
    assert_eq!(fs::metadata(store.join("slab_2.bin")).unwrap().len(), 640 << 10);
}

#[test]
fn a_read_only_cache_is_readable() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    let old = value(0, 40_000);
    admit(&open(&dir, 4), &old, SlabTier::Pin);
    let protect = |file: u32, folder: u32| {
        for entry in fs::read_dir(&store).unwrap() {
            fs::set_permissions(entry.unwrap().path(), Permissions::from_mode(file)).unwrap();
        }
        fs::set_permissions(&store, Permissions::from_mode(folder)).unwrap();
    };
    protect(0o444, 0o555);
    // Permissions do not bind root, which then opens the slab as its writer.
    let slab = Slab::open(&config(&dir, 4));
    protect(0o644, 0o755);
    assert!(cached(&slab.unwrap().unwrap(), &old));
}
