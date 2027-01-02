use std::collections::HashSet;

use tl_storage::{PackTrailerEntry, Storage, pack_has_only, read_pack_trailer};

use super::*;

#[tokio::test]
async fn chunks_are_aligned_and_recoverable_from_the_trailer() {
    let Fixture { objects, storage, .. } = fixture(0, None);
    let chunks: Vec<_> = [1, 64, 0, 100_000, 63, 65].into_iter().zip(0..).map(|(n, i)| noise(i, n)).collect();
    let mut pack = storage.pack("team");
    let id = pack.pack_id();
    let extents: Vec<_> =
        chunks.iter().map(|chunk| pack.push(chunk.clone(), raw_hash(chunk)).unwrap()).collect();
    let output = pack.finish().await.unwrap();
    assert_eq!((output.pack_id, &output.extents), (id, &extents));
    assert_eq!(output.key, format!("packs/team/{id:032x}.pk"));
    assert_eq!(objects.take(), (0, 0, 1));

    let (file, _) = objects.get(&output.key).await.unwrap().unwrap();
    assert_eq!(file.len() as u64, output.total_bytes);
    for (extent, chunk) in extents.iter().zip(&chunks) {
        assert_eq!(extent.offset % 64, 0);
        assert_eq!(file[extent.offset as usize..][..chunk.len()], chunk[..]);
    }
    assert_eq!(storage.read(&extents).await.unwrap(), chunks);

    let expected: Vec<_> =
        extents.iter().map(|e| PackTrailerEntry { offset: e.offset, len: e.len, hash: e.hash }).collect();
    assert_eq!(read_pack_trailer(&file).unwrap(), expected);
    let trailer = file.len() - (16 + 48 * chunks.len() + 8);
    for at in trailer..file.len() {
        let mut damaged = file.to_vec();
        damaged[at] ^= 1;
        assert!(read_pack_trailer(&damaged).is_err(), "byte {at}");
    }
    for len in [0, 7, 8, trailer, file.len() - 1] {
        assert!(read_pack_trailer(&file[..len]).is_err(), "{len} bytes");
    }
}

#[tokio::test]
async fn pack_ids_are_unique_version_7_uuids() {
    let Fixture { storage, .. } = fixture(0, None);
    let ids: Vec<_> = (0..10_000).map(|_| storage.pack("s").pack_id()).collect();
    assert_eq!(ids.iter().collect::<HashSet<_>>().len(), ids.len());
    assert!(ids.iter().all(|id| uuid::Uuid::from_u128(*id).get_version_num() == 7));
}

#[tokio::test]
async fn rejects_wrong_scopes_and_counts() {
    let Fixture { objects, storage, .. } = fixture(0, None);
    let chunk = Bytes::from_static(b"chunk");
    let hash = raw_hash(&chunk);
    for scope in ["", "..", "a/b", "/a", "a\\b", "a\n"] {
        assert!(storage.pack(scope).push(chunk.clone(), hash).is_err(), "{scope:?}");
    }
    let mut pack = storage.pack("s");
    for _ in 0..4096 {
        pack.push(chunk.clone(), hash).unwrap();
    }
    assert!(pack.push(chunk, hash).is_err());
    assert_eq!(pack.finish().await.unwrap().extents.len(), 4096);
    assert!(storage.pack("s").finish().await.is_err());
    assert_eq!(objects.take().2, 1);
}

#[tokio::test]
async fn a_pack_above_32_mib_round_trips() {
    let Fixture { storage, .. } = fixture(0, None);
    let chunks: Vec<_> = (0..5).map(|i| noise(i, (8 << 20) + 1)).collect();
    let extents = pack(&storage, &chunks).await;
    assert_eq!(storage.read(&extents).await.unwrap(), chunks);
}

#[cfg(debug_assertions)]
#[tokio::test]
#[should_panic(expected = "does not match its BLAKE3 hash")]
async fn debug_builds_catch_a_wrong_chunk_hash() {
    let Fixture { storage, .. } = fixture(0, None);
    let _ = storage.pack("s").push(Bytes::from_static(b"chunk"), [0; 32]);
}

/// A file of `data` bytes and a trailer with a correct length and checksum.
fn file(data: usize, chunks: &[(u64, u64)]) -> Vec<u8> {
    let mut trailer = b"TLPACKTR".to_vec();
    trailer.extend_from_slice(&1_u32.to_le_bytes());
    trailer.extend_from_slice(&(chunks.len() as u32).to_le_bytes());
    for (offset, len) in chunks {
        trailer.extend_from_slice(&[&offset.to_le_bytes()[..], &len.to_le_bytes(), &[0; 32]].concat());
    }
    trailer.extend_from_slice(&(trailer.len() as u32).to_le_bytes());
    trailer.extend_from_slice(&crc32fast::hash(&trailer).to_le_bytes());
    [vec![0; data], trailer].concat()
}

#[test]
fn rejects_impossible_trailers_with_a_valid_checksum() {
    assert_eq!(read_pack_trailer(&file(200, &[(0, 64), (64, 0), (64, 5), (128, 72)])).unwrap().len(), 4);
    assert_eq!(read_pack_trailer(&file(0, &[(0, 0); 4096])).unwrap().len(), 4096);
    for (what, bad) in [
        ("no chunks", file(64, &[])),
        ("too many chunks", file(0, &[(0, 0); 4097])),
        ("unaligned", file(200, &[(1, 5)])),
        ("overlapping", file(200, &[(0, 65), (64, 5)])),
        ("unordered", file(200, &[(64, 5), (0, 5)])),
        ("outside the data", file(200, &[(128, 73)])),
        ("overflowing", file(200, &[(64, u64::MAX)])),
    ] {
        assert!(read_pack_trailer(&bad).is_err(), "{what}");
    }
}

#[test]
fn a_pack_with_bytes_that_no_chunk_has_is_told_apart() {
    let only = |file: &[u8]| pack_has_only(file, &read_pack_trailer(file).unwrap());
    let chunks = [(0, 60), (64, 0), (64, 5), (128, 72)];
    assert!(only(&file(200, &chunks)));
    for (at, listed) in [(59, true), (60, false), (63, false), (64, true), (69, false), (127, false)] {
        let mut file = file(200, &chunks);
        file[at] = 1;
        assert_eq!(only(&file), listed, "byte {at}");
    }
    for (what, file) in [
        ("before the first chunk", file(69, &[(64, 5)])),
        ("between chunks", file(133, &[(0, 5), (128, 5)])),
        ("before the trailer", file(6, &[(0, 5)])),
    ] {
        assert!(!only(&file), "{what}");
    }
}
